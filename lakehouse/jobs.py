"""Pipeline steps: bronze ingest -> silver MERGE -> gold partition refresh -> quality checks.

Every step is deterministic and keyed by batch date, so any day can be replayed or backfilled
without duplicating or regressing data.
"""
from __future__ import annotations

from pathlib import Path

from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType

RAW_FIELDS = ["visit_id", "member_id", "caregiver_id", "payer_id", "service_code",
              "scheduled_start", "scheduled_end", "clock_in", "clock_out", "clock_in_method",
              "status", "updated_at"]
RAW_SCHEMA = StructType([StructField(f, StringType(), True) for f in RAW_FIELDS])
BRONZE_COLS = RAW_FIELDS + ["_batch_date", "_source_file", "_ingested_at"]


class QualityCheckFailed(RuntimeError):
    pass


def lpath(landing, *parts: str) -> str:
    """Join landing paths without mangling URIs like s3://bucket/landing."""
    return "/".join([str(landing).rstrip("/"), *parts])


# ----------------------------------------------------------------------------- reference data

def load_rates(spark, landing: str | Path) -> None:
    df = (spark.read.option("header", True).csv(lpath(landing, "rates.csv"))
          .select("payer_id", "service_code", F.col("rate_per_unit").cast("decimal(6,2)").alias("rate_per_unit")))
    df.writeTo("lake.ref.rates").overwritePartitions()   # unpartitioned table: replaces all rows atomically


# ----------------------------------------------------------------------------- bronze

def ingest_bronze(spark, landing: str | Path, batch_date: str) -> int:
    path = lpath(landing, f"batch_date={batch_date}", "visits.jsonl")
    df = (spark.read.schema(RAW_SCHEMA).json(path)
          .withColumn("_batch_date", F.lit(batch_date).cast("date"))
          .withColumn("_source_file", F.lit(f"batch_date={batch_date}/visits.jsonl"))
          .withColumn("_ingested_at", F.current_timestamp())
          .select(*BRONZE_COLS))
    df.writeTo("lake.bronze.visits_raw").overwritePartitions()   # replaces only this batch's partition
    return spark.table("lake.bronze.visits_raw").where(F.col("_batch_date") == F.lit(batch_date).cast("date")).count()


# ----------------------------------------------------------------------------- silver

def stage_batch(spark, batch_date: str) -> None:
    """Type, derive and de-duplicate one batch into the temp view `batch_visits` (one row per visit)."""
    spark.sql(f"""
        CREATE OR REPLACE TEMP VIEW batch_visits AS
        WITH typed AS (
            SELECT visit_id, member_id, caregiver_id, payer_id, service_code,
                   CAST(scheduled_start AS TIMESTAMP) AS scheduled_start,
                   CAST(scheduled_end   AS TIMESTAMP) AS scheduled_end,
                   CAST(clock_in        AS TIMESTAMP) AS clock_in,
                   CAST(clock_out       AS TIMESTAMP) AS clock_out,
                   clock_in_method, status,
                   CAST(updated_at      AS TIMESTAMP) AS updated_at,
                   _batch_date
            FROM lake.bronze.visits_raw
            WHERE _batch_date = DATE '{batch_date}'
        ),
        latest AS (
            SELECT *, ROW_NUMBER() OVER (PARTITION BY visit_id ORDER BY updated_at DESC, clock_out DESC NULLS LAST) AS rn
            FROM typed
        ),
        derived AS (
            SELECT *,
                   CAST((unix_timestamp(scheduled_end) - unix_timestamp(scheduled_start)) / 60 AS INT) AS scheduled_minutes,
                   CASE WHEN clock_in IS NOT NULL AND clock_out IS NOT NULL
                        THEN CAST((unix_timestamp(clock_out) - unix_timestamp(clock_in)) / 60 AS INT) END AS worked_minutes,
                   CASE WHEN clock_in IS NOT NULL
                        THEN CAST((unix_timestamp(clock_in) - unix_timestamp(scheduled_start)) / 60 AS INT) END AS minutes_late
            FROM latest WHERE rn = 1
        ),
        flagged AS (
            SELECT *,
                   CASE WHEN status = 'missed'          THEN 'missed_visit'
                        WHEN clock_out IS NULL          THEN 'missing_clock_out'
                        WHEN clock_in_method = 'manual' THEN 'manual_entry'
                        WHEN minutes_late > 15          THEN 'late_arrival'
                   END AS evv_exception
            FROM derived
        )
        SELECT visit_id, member_id, caregiver_id, payer_id, service_code,
               CAST(scheduled_start AS DATE)            AS service_date,
               date_format(scheduled_start, 'yyyy-MM')  AS service_month,
               scheduled_start, scheduled_end, clock_in, clock_out, clock_in_method, status,
               scheduled_minutes, worked_minutes, minutes_late,
               CASE WHEN status = 'completed' AND worked_minutes IS NOT NULL
                    THEN CAST(floor(least(worked_minutes, scheduled_minutes) / 15) AS INT) ELSE 0 END AS billable_units,
               evv_exception,
               evv_exception IS NULL                    AS is_evv_compliant,
               updated_at, _batch_date,
               current_timestamp()                      AS _merged_at
        FROM flagged
    """)


def merge_silver(spark, batch_date: str) -> list[str]:
    """Upsert the batch into silver. Only strictly newer versions overwrite, so replays and
    stale re-sends are no-ops. Returns the service months the batch touched."""
    stage_batch(spark, batch_date)
    spark.sql("""
        MERGE INTO lake.silver.visits t
        USING batch_visits s
        ON t.visit_id = s.visit_id
        WHEN MATCHED AND s.updated_at > t.updated_at THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *
    """)
    return sorted(r[0] for r in spark.sql("SELECT DISTINCT service_month FROM batch_visits").collect())


# ----------------------------------------------------------------------------- gold

def _in_list(months: list[str]) -> str:
    for m in months:
        if len(m) != 7 or m[4] != "-" or not (m[:4] + m[5:]).isdigit():
            raise ValueError(f"bad month {m!r}")
    return ", ".join(f"'{m}'" for m in months)


def refresh_gold(spark, months: list[str]) -> None:
    """Recompute only the month partitions the batch touched (dynamic partition overwrite),
    instead of rebuilding history: runtime and cost scale with the change, not the table."""
    if not months:
        return
    months_sql = _in_list(months)
    (spark.sql(f"""
        SELECT service_month, payer_id, caregiver_id,
               COUNT(*)                                                         AS visits,
               SUM(CASE WHEN is_evv_compliant THEN 1 ELSE 0 END)                AS compliant_visits,
               SUM(CASE WHEN evv_exception = 'manual_entry' THEN 1 ELSE 0 END)  AS manual_entries,
               SUM(CASE WHEN evv_exception = 'missing_clock_out' THEN 1 ELSE 0 END) AS missing_clock_outs,
               SUM(CASE WHEN evv_exception = 'late_arrival' THEN 1 ELSE 0 END)  AS late_arrivals,
               SUM(CASE WHEN evv_exception = 'missed_visit' THEN 1 ELSE 0 END)  AS missed_visits,
               CAST(SUM(billable_units) AS BIGINT)                              AS billable_units,
               ROUND(SUM(CASE WHEN is_evv_compliant THEN 1 ELSE 0 END) / COUNT(*), 4) AS evv_compliance_rate
        FROM lake.silver.visits
        WHERE service_month IN ({months_sql})
        GROUP BY service_month, payer_id, caregiver_id
    """).select(
        "service_month", "payer_id", "caregiver_id",
        F.col("visits").cast("bigint"), F.col("compliant_visits").cast("bigint"),
        F.col("manual_entries").cast("bigint"), F.col("missing_clock_outs").cast("bigint"),
        F.col("late_arrivals").cast("bigint"), F.col("missed_visits").cast("bigint"),
        F.col("billable_units").cast("bigint"), F.col("evv_compliance_rate").cast("double"))
     .writeTo("lake.gold.evv_caregiver_monthly").overwritePartitions())

    (spark.sql(f"""
        SELECT v.service_date, v.service_month, v.payer_id, v.service_code,
               COUNT(*)                                            AS visits,
               CAST(SUM(v.billable_units) AS BIGINT)               AS billable_units,
               CAST(SUM(v.billable_units * r.rate_per_unit) AS DECIMAL(12, 2)) AS est_revenue
        FROM lake.silver.visits v
        LEFT JOIN lake.ref.rates r ON r.payer_id = v.payer_id AND r.service_code = v.service_code
        WHERE v.service_month IN ({months_sql})
        GROUP BY v.service_date, v.service_month, v.payer_id, v.service_code
    """).select("service_date", "service_month", "payer_id", "service_code",
                F.col("visits").cast("bigint"), "billable_units", "est_revenue")
     .writeTo("lake.gold.payer_daily_revenue").overwritePartitions())


# ----------------------------------------------------------------------------- quality

def run_quality_checks(spark, batch_date: str, expected_bronze_rows: int, months: list[str]) -> dict[str, int]:
    """Each check counts violating rows; any non-zero count fails the batch."""
    months_sql = _in_list(months) if months else "''"
    checks = {
        "bronze_row_count_matches_source": abs(
            spark.table("lake.bronze.visits_raw").where(F.col("_batch_date") == F.lit(batch_date).cast("date")).count()
            - expected_bronze_rows),
        "silver_visit_id_unique": spark.sql(
            "SELECT COUNT(*) - COUNT(DISTINCT visit_id) FROM lake.silver.visits").first()[0],
        "silver_clock_out_after_clock_in": spark.sql(
            "SELECT COUNT(*) FROM lake.silver.visits WHERE clock_out < clock_in").first()[0],
        "silver_required_fields": spark.sql(
            "SELECT COUNT(*) FROM lake.silver.visits WHERE visit_id IS NULL OR payer_id IS NULL "
            "OR service_date IS NULL OR updated_at IS NULL").first()[0],
        "gold_units_reconcile_to_silver": spark.sql(f"""
            SELECT COUNT(*) FROM (
              SELECT s.service_month FROM
                (SELECT service_month, SUM(billable_units) u, COUNT(*) n FROM lake.silver.visits
                 WHERE service_month IN ({months_sql}) GROUP BY service_month) s
              FULL OUTER JOIN
                (SELECT service_month, SUM(billable_units) u, SUM(visits) n FROM lake.gold.evv_caregiver_monthly
                 WHERE service_month IN ({months_sql}) GROUP BY service_month) g
              ON s.service_month = g.service_month
              WHERE s.u IS NULL OR g.u IS NULL OR s.u <> g.u OR s.n <> g.n) x""").first()[0],
        "revenue_has_rate": spark.sql(f"""
            SELECT COUNT(*) FROM lake.gold.payer_daily_revenue
            WHERE service_month IN ({months_sql}) AND billable_units > 0 AND est_revenue IS NULL""").first()[0],
    }
    failed = {k: int(v) for k, v in checks.items() if v}
    if failed:
        raise QualityCheckFailed(f"batch {batch_date}: {failed}")
    return {k: int(v) for k, v in checks.items()}
