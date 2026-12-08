"""SparkSession factory with an Iceberg catalog named `lake`.

Local / CI:  Hadoop catalog on the local filesystem (LAKE_WAREHOUSE, default ./warehouse).
AWS:         LAKE_CATALOG_TYPE=glue  -> AWS Glue Data Catalog + S3FileIO, so the same tables are
             queryable from Athena (Trino engine) and Redshift Spectrum without copying data.
On EMR Serverless the Iceberg jars ship with the runtime, so set LAKE_SKIP_PACKAGES=1.
"""
from __future__ import annotations

import os

ICEBERG_VERSION = "1.6.1"
SPARK_SCALA = "3.5_2.12"
CATALOG = "lake"


def build_spark(app: str = "medicaid-iceberg-lakehouse", warehouse: str | None = None,
                catalog_type: str | None = None):
    from pyspark.sql import SparkSession

    catalog_type = catalog_type or os.environ.get("LAKE_CATALOG_TYPE", "hadoop")
    warehouse = warehouse or os.environ.get("LAKE_WAREHOUSE", os.path.abspath("warehouse"))
    packages = [f"org.apache.iceberg:iceberg-spark-runtime-{SPARK_SCALA}:{ICEBERG_VERSION}"]
    cat = f"spark.sql.catalog.{CATALOG}"

    b = (SparkSession.builder.appName(app)
         .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
         .config(cat, "org.apache.iceberg.spark.SparkCatalog")
         .config(f"{cat}.warehouse", warehouse)
         .config("spark.sql.session.timeZone", "UTC")
         # runtime / cost: adaptive execution coalesces small shuffle partitions
         .config("spark.sql.adaptive.enabled", "true")
         .config("spark.sql.adaptive.coalescePartitions.enabled", "true")
         .config("spark.sql.shuffle.partitions", os.environ.get("SPARK_SHUFFLE_PARTITIONS", "4"))
         .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
         .config("spark.ui.enabled", "false"))

    if catalog_type == "glue":
        packages.append(f"org.apache.iceberg:iceberg-aws-bundle:{ICEBERG_VERSION}")
        b = (b.config(f"{cat}.catalog-impl", "org.apache.iceberg.aws.glue.GlueCatalog")
              .config(f"{cat}.io-impl", "org.apache.iceberg.aws.s3.S3FileIO"))
    else:
        b = b.config(f"{cat}.type", "hadoop")

    if not os.environ.get("SPARK_MASTER_SET"):
        b = b.master(os.environ.get("SPARK_MASTER", "local[2]"))
    if not os.environ.get("LAKE_SKIP_PACKAGES"):
        b = b.config("spark.jars.packages", ",".join(packages))

    spark = b.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark
