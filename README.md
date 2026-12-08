# Medicaid Home Care Lakehouse: Spark + Apache Iceberg on AWS

![ci](https://github.com/msalman6040/medicaid-iceberg-lakehouse/actions/workflows/ci.yml/badge.svg)

A medallion lakehouse for home care **EVV (electronic visit verification)** data, built with
**PySpark and Apache Iceberg** and designed to run on **AWS**: Spark on EMR Serverless, Iceberg
tables in S3 registered in the Glue Data Catalog, queried by **Athena (Trino)** and **Redshift**,
orchestrated by **Airflow**, with infrastructure in **Terraform**.

It focuses on the parts that make pipelines trustworthy in production:

- **Incremental, idempotent, replayable.** Bronze replaces one batch partition atomically. Silver
  is a `MERGE` that only applies strictly newer versions. Gold rewrites only the month partitions
  a batch touched. Any day can be re-run or backfilled and the tables come out identical.
- **Late and messy data handled correctly.** Clock-outs that arrive a day or two late, exact
  duplicates, and stale re-sends of older versions all exist in the data, and tests prove silver
  always holds the latest version.
- **Runtime and cost.** Partition-scoped refresh instead of full rebuilds; hidden partitioning
  (`months(service_date)`) and write ordering for file pruning; merge-on-read upserts with scheduled
  compaction and snapshot expiry; adaptive query execution; an Athena workgroup with a per-query
  bytes-scanned limit.
- **Automated data quality.** Six checks run after every batch and stop the pipeline on failure.
- **Semantic layer.** Governed metric definitions (`semantic/metrics.yml`) compile to Spark SQL and
  transpile to Athena/Trino and Redshift, so every dashboard uses one definition of "EVV compliance".

Background: I spent 10 years running home care operations in Brooklyn, including using HHAeXchange
EVV data to cut aide clock-in/out non-compliance across ~320 aides. **All data here is synthetic.**

## Architecture

```
 EVV vendor drop (JSON Lines, daily)          rates.csv
          │                                       │
          ▼                                       ▼
 bronze.visits_raw  ── partition per batch ──►  ref.rates
 (text + lineage, atomic partition replace)
          │  type, derive, dedupe (latest version per visit)
          ▼
 silver.visits  ◄── MERGE INTO … WHEN MATCHED AND newer THEN UPDATE / WHEN NOT MATCHED THEN INSERT
 (one row per visit, months(service_date), merge-on-read, ordered by payer, date)
          │  recompute only touched months (dynamic partition overwrite)
          ▼
 gold.evv_caregiver_monthly      gold.payer_daily_revenue
          │
          ├──► semantic layer (metrics.yml) ─► Spark SQL / Athena-Trino / Redshift SQL
          ├──► Athena views & ad-hoc SQL (sql/athena, sql/trino)
          └──► Redshift Spectrum + materialized view for BI (sql/redshift)
```

| Layer | Table | Grain | Write pattern |
|---|---|---|---|
| bronze | `visits_raw` | every landed row | `overwritePartitions()` on `_batch_date` |
| silver | `visits` | one row per visit | `MERGE INTO` (newer `updated_at` wins), merge-on-read |
| gold | `evv_caregiver_monthly` | month × payer × caregiver | overwrite of touched `service_month` partitions |
| gold | `payer_daily_revenue` | day × payer × service code | overwrite of touched `service_month` partitions |
| ref | `rates` | payer × service code | full replace |

## Run it locally

Requires Java 17 and Python 3.10+.

```bash
pip install -r requirements.txt
python -m lakehouse.pipeline --generate --maintenance      # 14 daily batches + compaction
python -m lakehouse.pipeline --batch-date 2026-11-04       # replay one day: no changes
python -m lakehouse.pipeline --start 2026-10-27 --end 2026-10-31   # backfill a range
pytest -q
```

The first run downloads the Iceberg Spark runtime from Maven Central. Tables live in `./warehouse`
(an Iceberg Hadoop catalog). Set `LAKE_CATALOG_TYPE=glue` and `LAKE_WAREHOUSE=s3://…` to use the
Glue catalog instead. The code is the same.

## Semantic layer

```python
from lakehouse.semantic import SemanticLayer
sl = SemanticLayer.load()
sql = sl.compile(["evv_compliance_rate", "billable_hours"], by=["payer_id", "service_month"],
                 where={"service_month": "2026-11"})
spark.sql(sql).show()
print(sl.transpile(sql, "athena"))     # or "trino", "redshift"
```

Only declared metrics and dimensions are accepted and filter values are quoted, so self-service
queries can't inject SQL or invent a second definition of a KPI. A test checks the semantic layer
against the gold tables.

## Data-quality checks (every batch)

| Check | Rule |
|---|---|
| `bronze_row_count_matches_source` | rows in the bronze partition = lines in the landed file |
| `silver_visit_id_unique` | one row per visit |
| `silver_clock_out_after_clock_in` | no negative visit durations |
| `silver_required_fields` | key fields never null |
| `gold_units_reconcile_to_silver` | gold visits and billable units equal silver for every refreshed month |
| `revenue_has_rate` | every billable row found a contracted rate |

## Tests (GitHub Actions, real Spark + Iceberg)

- every batch passes quality checks; bronze keeps every landed row; silver has one row per visit
- silver holds the **latest** version even when stale versions are re-sent later
- gold is partitioned by month and reconciles to silver
- **replaying** a day changes nothing and rewrites only one gold partition (checked in snapshot metadata)
- **backfilling** a range changes nothing
- **time travel** to the first snapshot (`VERSION AS OF`)
- **compaction and snapshot expiry** reduce files without changing results
- semantic metrics match gold; SQL transpiles to Athena/Trino and Redshift; filter injection is rejected

A second CI job runs `terraform init` and `terraform validate` on the AWS stack.

## AWS deployment (`infra/`, `dags/`, `sql/`)

| Piece | What it does |
|---|---|
| `infra/` (Terraform) | S3 lake bucket (versioned, KMS-encrypted, public access blocked, lifecycle rules), Glue databases per namespace, Athena workgroup (engine v3, enforced settings, bytes-scanned cutoff), EMR Serverless Spark app with auto start/stop, least-privilege job role, optional Redshift Serverless |
| `dags/medicaid_lakehouse_aws.py` | Airflow: EMR Serverless Spark job per logical date → Redshift materialized-view refresh |
| `dags/medicaid_lakehouse_local.py` | Airflow: same pipeline on one host, with weekly compaction |
| `sql/athena/` | coaching worklist, time travel, Iceberg metadata tables, `OPTIMIZE` / `VACUUM` |
| `sql/trino/` | governed self-service views |
| `sql/redshift/` | Spectrum external schema over the Glue catalog + materialized view |

The AWS stack is validated in CI (`terraform validate`, DAG compile) but not deployed from this repo.

## Layout

```
lakehouse/   spark.py · tables.py · jobs.py · pipeline.py · maintenance.py · semantic.py · generate_data.py
semantic/    metrics.yml
sql/         athena/ · trino/ · redshift/
infra/       Terraform (S3, Glue, Athena, EMR Serverless, IAM, Redshift Serverless)
dags/        Airflow DAGs (local and AWS)
tests/       pytest: generator, semantic layer, Spark + Iceberg end-to-end
```

Related: [homecare-analytics-lakehouse](https://github.com/msalman6040/homecare-analytics-lakehouse)
(dbt + Airflow) and [medicaid-claims-analytics](https://github.com/msalman6040/medicaid-claims-analytics) (X12 835 claims).
