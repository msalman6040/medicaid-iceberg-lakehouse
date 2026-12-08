"""End-to-end tests on a real local Spark + Iceberg catalog (run in CI)."""
import pytest

pytest.importorskip("pyspark")

from lakehouse.generate_data import batch_dates  # noqa: E402
from lakehouse.jobs import _in_list  # noqa: E402
from lakehouse.pipeline import run, run_batch, source_rows  # noqa: E402
from lakehouse.semantic import SemanticLayer  # noqa: E402


def scalar(spark, sql):
    return spark.sql(sql).first()[0]


def test_every_batch_passes_quality_checks(lake):
    batches = [r for r in lake["results"] if "batch_date" in r]
    assert len(batches) == len(batch_dates(lake["landing"])) == 14
    assert all(r["checks_passed"] == 6 for r in batches)


def test_bronze_keeps_every_landed_row(lake):
    total = sum(source_rows(lake["landing"], d) for d in batch_dates(lake["landing"]))
    assert lake["spark"].table("lake.bronze.visits_raw").count() == total


def test_silver_has_exactly_one_row_per_visit(lake):
    spark = lake["spark"]
    distinct_source = scalar(spark, "SELECT COUNT(DISTINCT visit_id) FROM lake.bronze.visits_raw")
    assert spark.table("lake.silver.visits").count() == distinct_source


def test_silver_holds_latest_version_despite_stale_resends(lake):
    """Late clock-out corrections win; older re-sent versions never overwrite them."""
    spark = lake["spark"]
    mismatches = scalar(spark, """
        WITH latest AS (
            SELECT visit_id, MAX(CAST(updated_at AS TIMESTAMP)) AS updated_at
            FROM lake.bronze.visits_raw GROUP BY visit_id)
        SELECT COUNT(*) FROM latest l JOIN lake.silver.visits s USING (visit_id)
        WHERE s.updated_at <> l.updated_at""")
    assert mismatches == 0
    corrected = scalar(spark, """
        SELECT COUNT(*) FROM (SELECT visit_id FROM lake.bronze.visits_raw
                              GROUP BY visit_id HAVING COUNT(DISTINCT updated_at) > 1) c
        JOIN lake.silver.visits s USING (visit_id) WHERE s.status = 'completed' AND s.clock_out IS NOT NULL""")
    assert corrected > 10


def test_gold_is_partitioned_and_reconciles(lake):
    spark = lake["spark"]
    months = {r[0] for r in spark.sql("SELECT partition.service_month FROM lake.gold.evv_caregiver_monthly.partitions").collect()}
    assert months == {"2026-10", "2026-11"}
    assert scalar(spark, "SELECT SUM(billable_units) FROM lake.gold.evv_caregiver_monthly") == \
        scalar(spark, "SELECT SUM(billable_units) FROM lake.silver.visits")
    assert scalar(spark, "SELECT SUM(est_revenue) FROM lake.gold.payer_daily_revenue") > 0


def test_evv_rules(lake):
    spark = lake["spark"]
    assert scalar(spark, "SELECT COUNT(*) FROM lake.silver.visits WHERE is_evv_compliant AND evv_exception IS NOT NULL") == 0
    assert scalar(spark, "SELECT COUNT(*) FROM lake.silver.visits WHERE evv_exception = 'late_arrival' AND minutes_late <= 15") == 0
    assert scalar(spark, "SELECT COUNT(*) FROM lake.silver.visits WHERE billable_units * 15 > scheduled_minutes") == 0
    rate = float(scalar(spark, "SELECT AVG(CASE WHEN is_evv_compliant THEN 1.0 ELSE 0 END) FROM lake.silver.visits"))
    assert 0.6 < rate < 0.97


def test_replaying_a_batch_is_idempotent_and_only_touches_its_months(lake):
    spark = lake["spark"]
    fingerprint = """SELECT COUNT(*), SUM(billable_units), SUM(CASE WHEN is_evv_compliant THEN 1 ELSE 0 END),
                     MAX(updated_at) FROM lake.silver.visits"""
    before_silver = spark.sql(fingerprint).first()
    before_gold = spark.sql("SELECT service_month, SUM(visits), SUM(billable_units) FROM lake.gold.evv_caregiver_monthly "
                            "GROUP BY service_month ORDER BY 1").collect()
    last_commit = scalar(spark, "SELECT MAX(committed_at) FROM lake.gold.evv_caregiver_monthly.snapshots")

    result = run_batch(spark, lake["landing"], "2026-11-04")       # replay a November day
    assert result["months_refreshed"] == ["2026-11"]
    assert spark.sql(fingerprint).first() == before_silver
    after_gold = spark.sql("SELECT service_month, SUM(visits), SUM(billable_units) FROM lake.gold.evv_caregiver_monthly "
                           "GROUP BY service_month ORDER BY 1").collect()
    assert after_gold == before_gold
    # the replay committed a new gold snapshot that rewrote only the November partition, not October
    latest = spark.sql("SELECT summary FROM lake.gold.evv_caregiver_monthly.snapshots ORDER BY committed_at DESC LIMIT 1").first()[0]
    assert latest.get("changed-partition-count") == "1"
    assert scalar(spark, "SELECT MAX(committed_at) FROM lake.gold.evv_caregiver_monthly.snapshots") > last_commit


def test_full_rerun_changes_nothing(lake):
    spark = lake["spark"]
    q = "SELECT COUNT(*), SUM(billable_units) FROM lake.silver.visits"
    before = spark.sql(q).first()
    run(spark, lake["landing"], start="2026-10-27", end="2026-10-29")   # backfill a range again
    assert spark.sql(q).first() == before


def test_time_travel_to_first_snapshot(lake):
    spark = lake["spark"]
    first = spark.sql("SELECT snapshot_id FROM lake.silver.visits.snapshots ORDER BY committed_at LIMIT 1").first()[0]
    then = scalar(spark, f"SELECT COUNT(*) FROM lake.silver.visits VERSION AS OF {first}")
    now = spark.table("lake.silver.visits").count()
    assert 0 < then < now


def test_semantic_layer_matches_gold(lake):
    spark = lake["spark"]
    sl = SemanticLayer.load()
    rows = spark.sql(sl.compile(["visits", "billable_hours", "evv_compliance_rate"], by=["service_month"])).collect()
    by_month = {r["service_month"]: r for r in rows}
    gold = {r[0]: r for r in spark.sql("""SELECT service_month, SUM(visits), SUM(billable_units),
                                          SUM(compliant_visits) FROM lake.gold.evv_caregiver_monthly
                                          GROUP BY service_month""").collect()}
    for m, g in gold.items():
        assert by_month[m]["visits"] == g[1]
        assert float(by_month[m]["billable_hours"]) == pytest.approx(g[2] * 0.25)
        assert float(by_month[m]["evv_compliance_rate"]) == pytest.approx(g[3] / g[1])


def test_maintenance_compacts_without_changing_results(lake):
    from lakehouse.maintenance import compact, expire_snapshots
    spark = lake["spark"]
    q = "SELECT COUNT(*), SUM(billable_units) FROM lake.silver.visits"
    before = spark.sql(q).first()
    files_before = scalar(spark, "SELECT COUNT(*) FROM lake.silver.visits.data_files")
    res = compact(spark, "silver.visits")
    assert res["rewritten_files"] >= res["added_files"]
    assert scalar(spark, "SELECT COUNT(*) FROM lake.silver.visits.data_files") <= files_before
    expire_snapshots(spark, "silver.visits", keep_days=0, retain_last=2)
    assert spark.sql(q).first() == before
    assert scalar(spark, "SELECT COUNT(*) FROM lake.silver.visits.snapshots") <= 2


def test_month_filter_guard():
    with pytest.raises(ValueError):
        _in_list(["2026-11'; DROP TABLE x; --"])
