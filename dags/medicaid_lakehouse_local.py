"""Daily lakehouse run on a single Spark host (dev / small deployments).

Each run processes the batch for its logical date. Because every step is keyed by batch date and
idempotent, Airflow retries, `airflow dags backfill` and manual re-runs are all safe.
"""
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator

REPO = "/opt/medicaid-iceberg-lakehouse"

with DAG(
    dag_id="medicaid_lakehouse_local",
    start_date=datetime(2026, 10, 27),
    schedule="30 5 * * *",              # after the EVV vendor's nightly drop
    catchup=True,                        # backfills missed days in order
    max_active_runs=1,                   # MERGE batches apply in date order
    default_args={"retries": 2, "retry_delay": timedelta(minutes=10)},
    tags=["medicaid", "iceberg", "spark"],
) as dag:
    run_batch = BashOperator(
        task_id="bronze_silver_gold_checks",
        bash_command=f"cd {REPO} && python -m lakehouse.pipeline --batch-date {{{{ ds }}}}",
    )
    maintenance = BashOperator(
        task_id="weekly_compaction",
        bash_command=(f"cd {REPO} && "
                      "if [ $(date -d {{ ds }} +%u) -eq 7 ]; then "
                      "python -m lakehouse.pipeline --batch-date {{ ds }} --maintenance; fi"),
    )
    run_batch >> maintenance
