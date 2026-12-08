"""Tests that need no Spark: data generator and semantic-layer compiler (run against SQLite)."""
import json
import sqlite3
from collections import defaultdict

import pytest

from lakehouse.generate_data import batch_dates, generate
from lakehouse.semantic import SemanticError, SemanticLayer


def _rows(landing):
    for d in batch_dates(landing):
        with (landing / f"batch_date={d}" / "visits.jsonl").open() as f:
            for line in f:
                yield d, json.loads(line)


def test_generator_is_deterministic(tmp_path):
    a, b = generate(tmp_path / "a"), generate(tmp_path / "b")
    for d in batch_dates(a):
        assert (a / f"batch_date={d}" / "visits.jsonl").read_text() == (b / f"batch_date={d}" / "visits.jsonl").read_text()


def test_generator_produces_the_hard_cases(landing):
    versions, months, seen, dupes = defaultdict(set), set(), set(), 0
    for _, r in _rows(landing):
        versions[r["visit_id"]].add(r["updated_at"])
        months.add(r["scheduled_start"][:7])
        key = json.dumps(r, sort_keys=True)
        dupes += key in seen
        seen.add(key)
    assert sum(len(v) > 1 for v in versions.values()) > 10, "need late corrections"
    assert dupes > 5, "need duplicate rows"
    assert months == {"2026-10", "2026-11"}, "batches should straddle two months"


SAMPLE = [  # service_month, payer_id, is_evv_compliant, evv_exception, billable_units
    ("2026-10", "MLTC-A", 1, None, 16),
    ("2026-10", "MLTC-A", 0, "late_arrival", 16),
    ("2026-11", "MLTC-A", 1, None, 32),
    ("2026-11", "MMC-B", 0, "manual_entry", 24),
    ("2026-11", "MMC-B", 1, None, 24),
]


@pytest.fixture
def db():
    con = sqlite3.connect(":memory:")
    con.execute("CREATE TABLE visits (service_month, payer_id, is_evv_compliant, evv_exception, billable_units)")
    con.executemany("INSERT INTO visits VALUES (?,?,?,?,?)", SAMPLE)
    return con


def test_compiled_metrics_compute_correctly(db):
    sl = SemanticLayer.load()
    sql = sl.compile(["visits", "evv_compliance_rate", "late_arrival_rate", "billable_hours"],
                     by=["payer_id"], table="visits").replace("AS DOUBLE", "AS REAL")
    rows = {r[0]: r[1:] for r in db.execute(sql)}
    assert rows["MLTC-A"] == (3, pytest.approx(2 / 3), pytest.approx(1 / 3), 16.0)
    assert rows["MMC-B"] == (2, 0.5, 0.0, 12.0)


def test_filters_are_quoted_and_validated(db):
    sl = SemanticLayer.load()
    sql = sl.compile(["visits"], where={"payer_id": "x' OR '1'='1"}, table="visits")
    assert db.execute(sql).fetchall() == [(0,)]
    with pytest.raises(SemanticError):
        sl.compile(["visits"], by=["ssn"])
    with pytest.raises(SemanticError):
        sl.compile(["revenue_we_made_up"])


def test_list_filter(db):
    sl = SemanticLayer.load()
    sql = sl.compile(["visits"], where={"service_month": ["2026-10", "2026-11"]}, table="visits")
    assert db.execute(sql).fetchone()[0] == 5


def test_transpiles_to_athena_trino_and_redshift():
    pytest.importorskip("sqlglot")
    sl = SemanticLayer.load()
    sql = sl.compile(["evv_compliance_rate", "billable_hours"], by=["payer_id", "service_month"],
                     where={"service_month": "2026-11"})
    for dialect in ("trino", "athena", "redshift"):
        out = sl.transpile(sql, dialect)
        assert "NULLIF" in out.upper() and "lake.silver.visits" in out
