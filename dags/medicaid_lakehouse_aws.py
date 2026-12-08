"""Daily lakehouse run on AWS: Spark on EMR Serverless, Iceberg tables in the Glue catalog,
then a Redshift materialized-view refresh for BI. Infrastructure: infra/ (Terraform)."""
from datetime import datetime, timedelta

from airflow import DAG
from airflow.models import Variable
from airflow.providers.amazon.aws.operators.emr import EmrServerlessStartJobOperator
from airflow.providers.amazon.aws.operators.redshift_data import RedshiftDataOperator

APP_ID = Variable.get("lake_emr_app_id", default_var="")
ROLE_ARN = Variable.get("lake_spark_role_arn", default_var="")
BUCKET = Variable.get("lake_bucket", default_var="")

SPARK_CONF = " ".join([
    "--conf spark.sql.catalog.lake=org.apache.iceberg.spark.SparkCatalog",
    "--conf spark.sql.catalog.lake.catalog-impl=org.apache.iceberg.aws.glue.GlueCatalog",
    "--conf spark.sql.catalog.lake.io-impl=org.apache.iceberg.aws.s3.S3FileIO",
    f"--conf spark.sql.catalog.lake.warehouse=s3://{BUCKET}/warehouse",
    "--conf spark.sql.extensions=org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
    "--conf spark.jars=/usr/share/aws/iceberg/lib/iceberg-spark3-runtime.jar",
    "--conf spark.emr-serverless.driverEnv.SPARK_MASTER_SET=1",
    "--conf spark.emr-serverless.driverEnv.LAKE_SKIP_PACKAGES=1",
    "--conf spark.emr-serverless.driverEnv.LAKE_CATALOG_TYPE=glue",
    f"--conf spark.emr-serverless.driverEnv.LAKE_WAREHOUSE=s3://{BUCKET}/warehouse",
    f"--conf spark.submit.pyFiles=s3://{BUCKET}/code/lakehouse.zip",
])

with DAG(
    dag_id="medicaid_lakehouse_aws",
    start_date=datetime(2026, 10, 27),
    schedule="30 5 * * *",
    catchup=True,
    max_active_runs=1,
    default_args={"retries": 2, "retry_delay": timedelta(minutes=10)},
    tags=["medicaid", "iceberg", "emr-serverless", "redshift"],
) as dag:
    spark_batch = EmrServerlessStartJobOperator(
        task_id="spark_bronze_silver_gold",
        application_id=APP_ID,
        execution_role_arn=ROLE_ARN,
        job_driver={"sparkSubmit": {
            "entryPoint": f"s3://{BUCKET}/code/run_pipeline.py",
            "entryPointArguments": ["--landing", f"s3://{BUCKET}/landing", "--batch-date", "{{ ds }}"],
            "sparkSubmitParameters": SPARK_CONF,
        }},
        configuration_overrides={"monitoringConfiguration": {
            "s3MonitoringConfiguration": {"logUri": f"s3://{BUCKET}/emr-logs/"}}},
    )
    refresh_bi = RedshiftDataOperator(
        task_id="refresh_redshift_mv",
        workgroup_name="medicaid-lakehouse-bi",
        database="analytics",
        sql="REFRESH MATERIALIZED VIEW mv_evv_compliance_daily;",
        wait_for_completion=True,
    )
    spark_batch >> refresh_bi
