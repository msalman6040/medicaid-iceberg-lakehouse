-- Athena (engine v3, Trino) queries over the Iceberg tables registered in the AWS Glue Data Catalog.
-- Glue databases bronze / silver / gold / ref are the Spark namespaces of the Iceberg catalog `lake`.

-- 1. Aides to coach this month: lowest EVV compliance with at least 10 visits.
--    Partition pruning: Iceberg hidden partitioning on months(service_date) skips other months' files.
SELECT caregiver_id,
       COUNT(*)                                                       AS visits,
       ROUND(AVG(CASE WHEN is_evv_compliant THEN 1.0 ELSE 0 END), 3)  AS evv_compliance_rate,
       COUNT_IF(evv_exception = 'manual_entry')                       AS manual_entries,
       COUNT_IF(evv_exception = 'late_arrival')                       AS late_arrivals,
       COUNT_IF(evv_exception = 'missing_clock_out')                  AS missing_clock_outs
FROM silver.visits
WHERE service_date >= DATE '2026-11-01' AND service_date < DATE '2026-12-01'
GROUP BY caregiver_id
HAVING COUNT(*) >= 10
ORDER BY evv_compliance_rate
LIMIT 20;

-- 2. Time travel: what did silver say before yesterday's corrections arrived?
SELECT COUNT(*) AS visits_missing_clock_out
FROM silver.visits FOR TIMESTAMP AS OF (current_timestamp - INTERVAL '1' DAY)
WHERE evv_exception = 'missing_clock_out';

-- 3. Iceberg metadata: snapshot history and file sizes (spot small-file problems before they cost money).
SELECT committed_at, snapshot_id, operation, summary['added-data-files'] AS added_files,
       summary['added-records'] AS added_records
FROM silver."visits$snapshots"
ORDER BY committed_at DESC
LIMIT 20;

SELECT partition, record_count, file_count, total_size
FROM silver."visits$partitions";

-- 4. Revenue by payer and month from the published gold dataset.
SELECT service_month, payer_id, SUM(billable_units) / 4.0 AS billable_hours, SUM(est_revenue) AS est_revenue
FROM gold.payer_daily_revenue
GROUP BY service_month, payer_id
ORDER BY service_month, payer_id;
