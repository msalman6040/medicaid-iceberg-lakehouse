"""Iceberg table maintenance: compaction and snapshot expiry.

Daily MERGEs leave many small data files and merge-on-read delete files. Compacting them keeps
scan time (and Athena bytes-scanned cost) down; expiring old snapshots bounds metadata and storage.
"""
from __future__ import annotations

from datetime import datetime, timedelta, timezone

TABLES = ["silver.visits", "gold.evv_caregiver_monthly", "gold.payer_daily_revenue", "bronze.visits_raw"]


def compact(spark, table: str, min_input_files: int = 2) -> dict:
    row = spark.sql(f"""
        CALL lake.system.rewrite_data_files(
            table => '{table}',
            options => map('min-input-files', '{min_input_files}', 'delete-file-threshold', '1')
        )""").first()
    d = row.asDict()
    return {"table": table, "rewritten_files": d.get("rewritten_data_files_count", 0),
            "added_files": d.get("added_data_files_count", 0)}


def expire_snapshots(spark, table: str, keep_days: int = 7, retain_last: int = 5) -> dict:
    cutoff = (datetime.now(timezone.utc) - timedelta(days=keep_days)).strftime("%Y-%m-%d %H:%M:%S")
    row = spark.sql(f"""
        CALL lake.system.expire_snapshots(
            table => '{table}', older_than => TIMESTAMP '{cutoff}', retain_last => {retain_last}
        )""").first()
    return {"table": table, **{k: v for k, v in row.asDict().items() if v}}


def run_maintenance(spark, keep_days: int = 7) -> list[dict]:
    out = []
    for t in TABLES:
        out.append(compact(spark, t))
        out.append(expire_snapshots(spark, t, keep_days=keep_days))
    return out
