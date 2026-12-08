-- Redshift Serverless: query the same Iceberg tables in place through the Glue catalog
-- (no COPY), then materialize the hot dashboard aggregate inside Redshift.

CREATE EXTERNAL SCHEMA IF NOT EXISTS medicaid_lake
FROM DATA CATALOG
DATABASE 'silver'
IAM_ROLE default;

-- Materialized view refreshed after each pipeline run (Airflow task) so BI reads stay fast and cheap.
CREATE MATERIALIZED VIEW mv_evv_compliance_daily
AS
SELECT service_date,
       payer_id,
       COUNT(*)                                                          AS visits,
       SUM(CASE WHEN is_evv_compliant THEN 1 ELSE 0 END)                 AS compliant_visits,
       SUM(billable_units)                                               AS billable_units
FROM medicaid_lake.visits
GROUP BY service_date, payer_id;

REFRESH MATERIALIZED VIEW mv_evv_compliance_daily;

-- Dashboard query
SELECT service_date, payer_id,
       compliant_visits::FLOAT / NULLIF(visits, 0) AS evv_compliance_rate,
       billable_units / 4.0                        AS billable_hours
FROM mv_evv_compliance_daily
WHERE service_date >= DATEADD(day, -30, CURRENT_DATE)
ORDER BY service_date, payer_id;
