-- Athena-native Iceberg maintenance (alternative to the Spark procedures in lakehouse/maintenance.py).
OPTIMIZE silver.visits REWRITE DATA USING BIN_PACK
WHERE service_date >= DATE '2026-11-01';

VACUUM silver.visits;
