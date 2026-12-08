"""Iceberg DDL. Every statement is idempotent so the pipeline can create-or-reuse on each run."""

DDL = [
    "CREATE NAMESPACE IF NOT EXISTS lake.bronze",
    "CREATE NAMESPACE IF NOT EXISTS lake.silver",
    "CREATE NAMESPACE IF NOT EXISTS lake.gold",
    "CREATE NAMESPACE IF NOT EXISTS lake.ref",

    # Bronze: exactly what landed, as text, plus lineage. One partition per batch date,
    # replaced atomically on reload, so replays never double-count.
    """
    CREATE TABLE IF NOT EXISTS lake.bronze.visits_raw (
        visit_id STRING, member_id STRING, caregiver_id STRING, payer_id STRING,
        service_code STRING, scheduled_start STRING, scheduled_end STRING,
        clock_in STRING, clock_out STRING, clock_in_method STRING, status STRING,
        updated_at STRING,
        _batch_date DATE, _source_file STRING, _ingested_at TIMESTAMP
    ) USING iceberg
    PARTITIONED BY (_batch_date)
    TBLPROPERTIES ('format-version' = '2')
    """,

    # Silver: one current row per visit, maintained with MERGE. Hidden partitioning by month
    # means queries filter on service_date and Iceberg prunes files without a partition column.
    # Merge-on-read keeps daily upserts cheap; compaction (maintenance.py) folds the delete files.
    """
    CREATE TABLE IF NOT EXISTS lake.silver.visits (
        visit_id STRING, member_id STRING, caregiver_id STRING, payer_id STRING,
        service_code STRING, service_date DATE, service_month STRING,
        scheduled_start TIMESTAMP, scheduled_end TIMESTAMP,
        clock_in TIMESTAMP, clock_out TIMESTAMP, clock_in_method STRING, status STRING,
        scheduled_minutes INT, worked_minutes INT, minutes_late INT, billable_units INT,
        evv_exception STRING, is_evv_compliant BOOLEAN,
        updated_at TIMESTAMP, _batch_date DATE, _merged_at TIMESTAMP
    ) USING iceberg
    PARTITIONED BY (months(service_date))
    TBLPROPERTIES (
        'format-version' = '2',
        'write.merge.mode' = 'merge-on-read',
        'write.update.mode' = 'merge-on-read',
        'write.delete.mode' = 'merge-on-read',
        'write.target-file-size-bytes' = '134217728',
        'write.metadata.delete-after-commit.enabled' = 'true',
        'write.metadata.previous-versions-max' = '50'
    )
    """,
    # sort within files so min/max stats prune well for payer and date filters
    "ALTER TABLE lake.silver.visits WRITE ORDERED BY payer_id, service_date",

    # Gold: published datasets, partitioned by month so a batch only rewrites the months it touched.
    """
    CREATE TABLE IF NOT EXISTS lake.gold.evv_caregiver_monthly (
        service_month STRING, payer_id STRING, caregiver_id STRING,
        visits BIGINT, compliant_visits BIGINT, manual_entries BIGINT, missing_clock_outs BIGINT,
        late_arrivals BIGINT, missed_visits BIGINT, billable_units BIGINT, evv_compliance_rate DOUBLE
    ) USING iceberg
    PARTITIONED BY (service_month)
    TBLPROPERTIES ('format-version' = '2')
    """,
    """
    CREATE TABLE IF NOT EXISTS lake.gold.payer_daily_revenue (
        service_date DATE, service_month STRING, payer_id STRING, service_code STRING,
        visits BIGINT, billable_units BIGINT, est_revenue DECIMAL(12, 2)
    ) USING iceberg
    PARTITIONED BY (service_month)
    TBLPROPERTIES ('format-version' = '2')
    """,
    """
    CREATE TABLE IF NOT EXISTS lake.ref.rates (
        payer_id STRING, service_code STRING, rate_per_unit DECIMAL(6, 2)
    ) USING iceberg
    """,
]


def create_tables(spark) -> None:
    for stmt in DDL:
        spark.sql(stmt)
