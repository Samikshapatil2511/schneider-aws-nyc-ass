import os
import logging
from typing import Dict, Any
from dataclasses import dataclass

from etl.utils.constants import (
    AZURE_STORAGE_ACCOUNT,
    AZURE_CONTAINER,
    AZURE_PATH,
    AZURE_SAS_TOKEN,
    DEFAULT_AWS_REGION,
    DEFAULT_S3_BUCKET_NAME,
    DEFAULT_GLUE_JOB_NAME,
    DEFAULT_GLUE_WORKER_TYPE,
    DEFAULT_GLUE_NUM_WORKERS,
    DEFAULT_GLUE_TIMEOUT_MINUTES,
    DEFAULT_GLUE_MAX_RETRIES,
    DEFAULT_GLUE_VERSION,
    DEFAULT_ENVIRONMENT,
    DEFAULT_NULL_THRESHOLD_PCT,
    DEFAULT_DUPLICATE_THRESHOLD_PCT,
    BRONZE_TABLE,
    SILVER_TABLE,
    GOLD_TABLE,
    S3_BRONZE_PREFIX,
    S3_SILVER_PREFIX,
    S3_GOLD_PREFIX,
    S3_SCRIPTS_PREFIX,
    build_s3_path,
    build_glue_default_arguments,
    build_spark_iceberg_config,
)

logger = logging.getLogger(__name__)


@dataclass
class AzureConfig:
    storage_account: str = AZURE_STORAGE_ACCOUNT
    container: str = AZURE_CONTAINER
    path: str = AZURE_PATH
    sas_token: str = AZURE_SAS_TOKEN


@dataclass
class S3Config:
    bucket_name: str
    bronze_path: str
    silver_path: str
    gold_path: str
    scripts_path: str

    @classmethod
    def from_bucket(cls, bucket_name: str):
        return cls(
            bucket_name=bucket_name,
            bronze_path=build_s3_path(bucket_name, S3_BRONZE_PREFIX),
            silver_path=build_s3_path(bucket_name, S3_SILVER_PREFIX),
            gold_path=build_s3_path(bucket_name, S3_GOLD_PREFIX),
            scripts_path=build_s3_path(bucket_name, S3_SCRIPTS_PREFIX),
        )


@dataclass
class GlueConfig:
    job_name: str = DEFAULT_GLUE_JOB_NAME
    worker_type: str = DEFAULT_GLUE_WORKER_TYPE
    number_of_workers: int = DEFAULT_GLUE_NUM_WORKERS
    timeout_minutes: int = DEFAULT_GLUE_TIMEOUT_MINUTES
    max_retries: int = DEFAULT_GLUE_MAX_RETRIES
    glue_version: str = DEFAULT_GLUE_VERSION


@dataclass
class TableConfig:
    bronze_table: str = BRONZE_TABLE
    silver_table: str = SILVER_TABLE
    gold_table: str = GOLD_TABLE


@dataclass
class DataQualityConfig:
    enable_quality_checks: bool = True
    null_threshold_percentage: float = DEFAULT_NULL_THRESHOLD_PCT
    duplicate_threshold_percentage: float = DEFAULT_DUPLICATE_THRESHOLD_PCT
    range_check_enabled: bool = True
    date_validation_enabled: bool = True


class PipelineConfig:

    def __init__(self):
        self.azure = AzureConfig()
        self.glue = GlueConfig()
        self.tables = TableConfig()
        self.quality = DataQualityConfig()

        self.s3 = self._load_s3_config()

        self.environment = self._get_environment()
        self.region = self._get_aws_region()

        logger.info(
            f"Pipeline configuration loaded for environment: {self.environment}"
        )

    def _load_s3_config(self) -> S3Config:
        bucket_name = os.environ.get('S3_BUCKET_NAME', DEFAULT_S3_BUCKET_NAME)
        return S3Config.from_bucket(bucket_name)

    def _get_environment(self) -> str:
        return os.environ.get('ENVIRONMENT', DEFAULT_ENVIRONMENT)

    def _get_aws_region(self) -> str:
        return os.environ.get('AWS_REGION', DEFAULT_AWS_REGION)

    def get_job_arguments(self) -> Dict[str, str]:
        return build_glue_default_arguments(self.s3.bucket_name, self.region)

    def get_spark_config(self) -> Dict[str, str]:
        config = build_spark_iceberg_config(self.s3.bucket_name, self.region)
        config.update({
            "spark.sql.adaptive.enabled": "true",
            "spark.sql.adaptive.coalescePartitions.enabled": "true",
            "spark.sql.adaptive.skewJoin.enabled": "true",
            "spark.sql.adaptive.localShuffleReader.enabled": "true",
        })
        return config

    def get_data_quality_thresholds(self) -> Dict[str, float]:
        return {
            "null_threshold": self.quality.null_threshold_percentage,
            "duplicate_threshold": self.quality.duplicate_threshold_percentage,
            "min_fare_amount": 0.0,
            "max_fare_amount": 1000.0,
            "min_trip_distance": 0.0,
            "max_trip_distance": 100.0,
            "min_passenger_count": 1,
            "max_passenger_count": 10,
            "max_trip_duration_hours": 24
        }

    def get_table_schemas(self) -> Dict[str, Dict[str, str]]:
        return {
            "bronze": {
                "vendorID": "string",
                "tpepPickupDateTime": "timestamp",
                "tpepDropoffDateTime": "timestamp",
                "passengerCount": "int",
                "tripDistance": "double",
                "puLocationId": "string",
                "doLocationId": "string",
                "rateCodeId": "int",
                "storeAndFwdFlag": "string",
                "paymentType": "string",
                "fareAmount": "double",
                "extra": "double",
                "mtaTax": "double",
                "improvementSurcharge": "string",
                "tipAmount": "double",
                "tollsAmount": "double",
                "totalAmount": "double",
                "puYear": "int",
                "puMonth": "int",
                "source_file": "string",
                "ingestion_timestamp": "timestamp",
                "processing_date": "date"
            },
            "silver": {
                "vendorID": "string",
                "tpepPickupDateTime": "timestamp",
                "tpepDropoffDateTime": "timestamp",
                "passengerCount": "int",
                "tripDistance": "double",
                "puLocationId": "string",
                "doLocationId": "string",
                "rateCodeId": "int",
                "storeAndFwdFlag": "string",
                "paymentType": "string",
                "payment_type_clean": "string",
                "fareAmount": "double",
                "extra": "double",
                "mtaTax": "double",
                "improvementSurcharge": "string",
                "tipAmount": "double",
                "tollsAmount": "double",
                "totalAmount": "double",
                "puYear": "int",
                "puMonth": "int",
                "trip_duration_minutes": "double",
                "source_file": "string",
                "ingestion_timestamp": "timestamp",
                "processing_date": "date",
                "processing_timestamp": "timestamp"
            }
        }

    def validate_configuration(self) -> bool:
        try:
            required_vars = ['AWS_REGION']
            missing_vars = [
                var for var in required_vars if not os.environ.get(var)
            ]

            if missing_vars:
                logger.warning(
                    f"Missing environment variables: {missing_vars}"
                )

            if not self.s3.bucket_name or len(self.s3.bucket_name) < 3:
                logger.error("Invalid S3 bucket name")
                return False

            if (
                self.glue.number_of_workers < 1
                or self.glue.number_of_workers > 100
            ):
                logger.error("Invalid number of workers")
                return False

            if (
                self.glue.timeout_minutes < 1
                or self.glue.timeout_minutes > 2880
            ):
                logger.error("Invalid timeout value")
                return False

            logger.info("Configuration validation passed")
            return True

        except Exception as e:
            logger.error(f"Configuration validation failed: {str(e)}")
            return False

    def to_dict(self) -> Dict[str, Any]:
        return {
            "environment": self.environment,
            "region": self.region,
            "azure": {
                "storage_account": self.azure.storage_account,
                "container": self.azure.container,
                "path": self.azure.path
            },
            "s3": {
                "bucket_name": self.s3.bucket_name,
                "bronze_path": self.s3.bronze_path,
                "silver_path": self.s3.silver_path,
                "gold_path": self.s3.gold_path
            },
            "glue": {
                "job_name": self.glue.job_name,
                "worker_type": self.glue.worker_type,
                "number_of_workers": self.glue.number_of_workers,
                "timeout_minutes": self.glue.timeout_minutes
            },
            "tables": {
                "bronze_table": self.tables.bronze_table,
                "silver_table": self.tables.silver_table,
                "gold_table": self.tables.gold_table
            }
        }


def load_config() -> PipelineConfig:
    config = PipelineConfig()

    if not config.validate_configuration():
        raise ValueError("Invalid pipeline configuration")

    return config
