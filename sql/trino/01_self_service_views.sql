-- Trino views that expose governed, self-service datasets on top of the Iceberg catalog `lake`.
-- Definitions mirror semantic/metrics.yml so dashboards and ad-hoc SQL agree.

CREATE OR REPLACE VIEW lake.gold.v_evv_compliance_by_payer AS
SELECT service_month,
       payer_id,
       COUNT(*)                                                                  AS visits,
       CAST(SUM(CASE WHEN is_evv_compliant THEN 1 ELSE 0 END) AS DOUBLE)
           / NULLIF(COUNT(*), 0)                                                 AS evv_compliance_rate,
       SUM(billable_units) * 0.25                                                AS billable_hours
FROM lake.silver.visits
GROUP BY service_month, payer_id;

CREATE OR REPLACE VIEW lake.gold.v_open_evv_exceptions AS
SELECT visit_id, service_date, payer_id, caregiver_id, member_id, evv_exception, minutes_late
FROM lake.silver.visits
WHERE evv_exception IS NOT NULL
  AND service_date >= current_date - INTERVAL '14' DAY;
