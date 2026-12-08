"""Run the lakehouse for one batch, a date range (backfill), or every landed batch.

    python -m lakehouse.pipeline --generate                     # synthetic data + all batches
    python -m lakehouse.pipeline --batch-date 2026-11-03        # replay one day (idempotent)
    python -m lakehouse.pipeline --start 2026-11-01 --end 2026-11-05 --maintenance
"""
from __future__ import annotations

import argparse
import json
import time
from pathlib import Path

from lakehouse.generate_data import batch_dates, generate
from lakehouse.jobs import ingest_bronze, load_rates, lpath, merge_silver, refresh_gold, run_quality_checks
from lakehouse.maintenance import run_maintenance
from lakehouse.tables import create_tables


def source_rows(landing: str | Path, batch_date: str, spark=None) -> int:
    """Count landed lines independently of the bronze write (local file or, on AWS, via Spark)."""
    path = lpath(landing, f"batch_date={batch_date}", "visits.jsonl")
    if "://" in str(landing):
        return spark.read.text(path).where("trim(value) <> ''").count()
    with open(path) as f:
        return sum(1 for line in f if line.strip())


def run_batch(spark, landing: str | Path, batch_date: str) -> dict:
    t0 = time.time()
    expected = source_rows(landing, batch_date, spark)
    bronze_rows = ingest_bronze(spark, landing, batch_date)
    months = merge_silver(spark, batch_date)
    refresh_gold(spark, months)
    checks = run_quality_checks(spark, batch_date, expected, months)
    return {"batch_date": batch_date, "bronze_rows": bronze_rows, "months_refreshed": months,
            "checks_passed": len(checks), "seconds": round(time.time() - t0, 1)}


def run(spark, landing: str | Path, start: str | None = None, end: str | None = None,
        maintenance: bool = False) -> list[dict]:
    create_tables(spark)
    load_rates(spark, landing)
    if start and start == end:
        dates = [start]                    # single batch: no directory listing needed (works on S3)
    else:
        dates = [d for d in batch_dates(landing) if (not start or d >= start) and (not end or d <= end)]
    results = [run_batch(spark, landing, d) for d in dates]
    if maintenance:
        results.append({"maintenance": run_maintenance(spark)})
    return results


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--landing", default="data/landing")
    ap.add_argument("--warehouse", default=None)
    ap.add_argument("--generate", action="store_true")
    ap.add_argument("--batch-date")
    ap.add_argument("--start")
    ap.add_argument("--end")
    ap.add_argument("--maintenance", action="store_true")
    a = ap.parse_args()
    if a.generate:
        generate(a.landing)
    from lakehouse.spark import build_spark
    spark = build_spark(warehouse=a.warehouse)
    start, end = (a.batch_date, a.batch_date) if a.batch_date else (a.start, a.end)
    for r in run(spark, a.landing, start, end, a.maintenance):
        print(json.dumps(r, default=str))
    for t in ["lake.silver.visits", "lake.gold.evv_caregiver_monthly", "lake.gold.payer_daily_revenue"]:
        print(t, spark.table(t).count(), "rows")
    spark.stop()


if __name__ == "__main__":
    main()
