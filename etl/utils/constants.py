"""Shared constants for the NYC Taxi Data Pipeline.

Single source of truth for default configuration values used across
ETL jobs, deployment scripts, and setup tooling.
"""

# AWS defaults
DEFAULT_AWS_REGION = "us-east-1"
DEFAULT_S3_BUCKET_NAME = "nyc-taxi-data-pipeline"
DEFAULT_GLUE_JOB_NAME = "nyc-taxi-etl-job"
DEFAULT_ENVIRONMENT = "dev"

# Azure Open Datasets connection
AZURE_STORAGE_ACCOUNT = "azureopendatastorage"
AZURE_CONTAINER = "nyctlc"
AZURE_PATH = "yellow"
AZURE_SAS_TOKEN = "r"

# Medallion-layer table names
BRONZE_TABLE = "bronze_nyc_taxi_trips"
SILVER_TABLE = "silver_nyc_taxi_trips"
GOLD_TABLE = "gold_monthly_metrics"

# S3 folder prefixes
S3_BRONZE_PREFIX = "bronze"
S3_SILVER_PREFIX = "silver"
S3_GOLD_PREFIX = "gold"
S3_SCRIPTS_PREFIX = "scripts"

# Glue job defaults
DEFAULT_GLUE_WORKER_TYPE = "G.1X"
DEFAULT_GLUE_NUM_WORKERS = 10
DEFAULT_GLUE_TIMEOUT_MINUTES = 2880
DEFAULT_GLUE_MAX_RETRIES = 2
DEFAULT_GLUE_VERSION = "4.0"

# Data quality thresholds
DEFAULT_NULL_THRESHOLD_PCT = 50.0
DEFAULT_DUPLICATE_THRESHOLD_PCT = 10.0

# Iceberg write options
ICEBERG_FORMAT = "iceberg"
ICEBERG_METADATA_OPTIONS = {
    "write.metadata.delete-after-commit.enabled": "true",
    "write.metadata.previous-versions-max": "1",
}

# Glue job default arguments (shared between deployer and config)
PYICEBERG_VERSION = "pyiceberg==0.5.0"


def build_s3_path(bucket: str, prefix: str) -> str:
    return f"s3://{bucket}/{prefix}"


def build_glue_default_arguments(
    bucket: str, region: str = DEFAULT_AWS_REGION
) -> dict:
    return {
        "--job-language": "python",
        "--job-bookmark-option": "job-bookmark-enable",
        "--enable-continuous-cloudwatch-log": "true",
        "--enable-metrics": "true",
        "--additional-python-modules": PYICEBERG_VERSION,
        "--conf": (
            "spark.sql.extensions="
            "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions"
        ),
        "--S3_BUCKET": bucket,
    }


def build_spark_iceberg_config(bucket: str, region: str = DEFAULT_AWS_REGION) -> dict:
    warehouse = build_s3_path(bucket, "warehouse")
    return {
        "spark.sql.extensions": (
            "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions"
        ),
        "spark.sql.catalog.glue_catalog": (
            "org.apache.iceberg.aws.glue.GlueCatalog"
        ),
        "spark.sql.catalog.glue_catalog.warehouse": warehouse,
        "spark.sql.catalog.glue_catalog.catalog-impl": (
            "org.apache.iceberg.aws.glue.GlueCatalog"
        ),
        "spark.sql.catalog.glue_catalog.io-impl": (
            "org.apache.iceberg.aws.s3.S3FileIO"
        ),
        "spark.sql.catalog.glue_catalog.s3.region": region,
        "spark.sql.catalog.glue_catalog.s3.endpoint": (
            f"https://s3.{region}.amazonaws.com"
        ),
    }
