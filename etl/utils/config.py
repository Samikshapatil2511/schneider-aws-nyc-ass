import os
import logging
from typing import Dict, Any, Optional
from dataclasses import dataclass

logger = logging.getLogger(__name__)


@dataclass
class AzureConfig:
    storage_account: str = "azureopendatastorage"
    container: str = "nyctlc"
    path: str = "yellow"
    sas_token: str = ""

    def __post_init__(self):
        if not self.sas_token:
            self.sas_token = os.environ.get('AZURE_SAS_TOKEN', 'r')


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
            bronze_path=f"s3://{bucket_name}/bronze",
            silver_path=f"s3://{bucket_name}/silver",
            gold_path=f"s3://{bucket_name}/gold",
            scripts_path=f"s3://{bucket_name}/scripts"
        )


@dataclass
class GlueConfig:
    job_name: str = "nyc-taxi-etl-job"
    worker_type: str = "G.1X"
    number_of_workers: int = 10
    timeout_minutes: int = 2880
    max_retries: int = 2
    glue_version: str = "4.0"


@dataclass
class TableConfig:
    bronze_table: str = "bronze_nyc_taxi_trips"
    silver_table: str = "silver_nyc_taxi_trips"
    gold_table: str = "gold_monthly_metrics"


@dataclass
class DataQualityConfig:
    enable_quality_checks: bool = True
    null_threshold_percentage: float = 50.0
    duplicate_threshold_percentage: float = 10.0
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
        
        logger.info(f"Pipeline configuration loaded for environment: {self.environment}")
    
    def _load_s3_config(self) -> S3Config:
        bucket_name = os.environ.get('S3_BUCKET_NAME', 'nyc-taxi-data-pipeline')
        return S3Config.from_bucket(bucket_name)
    
    def _get_environment(self) -> str:
        return os.environ.get('ENVIRONMENT', 'dev')
    
    def _get_aws_region(self) -> str:
        return os.environ.get('AWS_REGION', 'us-east-1')
    
    def get_job_arguments(self) -> Dict[str, str]:
        return {
            "--job-language": "python",
            "--job-bookmark-option": "job-bookmark-enable",
            "--enable-continuous-cloudwatch-log": "true",
            "--enable-metrics": "true",
            "--additional-python-modules": "pyiceberg==0.5.0",
            "--conf": "spark.sql.extensions=org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
            "--conf": f"spark.sql.catalog.glue_catalog=org.apache.iceberg.aws.glue.GlueCatalog",
            "--conf": f"spark.sql.catalog.glue_catalog.warehouse={self.s3.bronze_path}",
            "--conf": "spark.sql.catalog.glue_catalog.catalog-impl=org.apache.iceberg.aws.glue.GlueCatalog",
            "--conf": "spark.sql.catalog.glue_catalog.io-impl=org.apache.iceberg.aws.s3.S3FileIO",
            "--conf": f"spark.sql.catalog.glue_catalog.s3.region={self.region}",
            "--conf": f"spark.sql.catalog.glue_catalog.s3.endpoint=https://s3.{self.region}.amazonaws.com",
            "--S3_BUCKET": self.s3.bucket_name
        }
    
    def get_spark_config(self) -> Dict[str, str]:
        return {
            "spark.sql.extensions": "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
            "spark.sql.catalog.glue_catalog": "org.apache.iceberg.aws.glue.GlueCatalog",
            "spark.sql.catalog.glue_catalog.warehouse": self.s3.bronze_path,
            "spark.sql.catalog.glue_catalog.catalog-impl": "org.apache.iceberg.aws.glue.GlueCatalog",
            "spark.sql.catalog.glue_catalog.io-impl": "org.apache.iceberg.aws.s3.S3FileIO",
            f"spark.sql.catalog.glue_catalog.s3.region": self.region,
            f"spark.sql.catalog.glue_catalog.s3.endpoint": f"https://s3.{self.region}.amazonaws.com",
            "spark.sql.adaptive.enabled": "true",
            "spark.sql.adaptive.coalescePartitions.enabled": "true",
            "spark.sql.adaptive.skewJoin.enabled": "true",
            "spark.sql.adaptive.localShuffleReader.enabled": "true"
        }
    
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
            missing_vars = [var for var in required_vars if not os.environ.get(var)]
            
            if missing_vars:
                logger.warning(f"Missing environment variables: {missing_vars}")
            
            if not self.s3.bucket_name or len(self.s3.bucket_name) < 3:
                logger.error("Invalid S3 bucket name")
                return False
            
            if self.glue.number_of_workers < 1 or self.glue.number_of_workers > 100:
                logger.error("Invalid number of workers")
                return False
            
            if self.glue.timeout_minutes < 1 or self.glue.timeout_minutes > 2880:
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
                "path": self.azure.path,
                "sas_token": "***REDACTED***"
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