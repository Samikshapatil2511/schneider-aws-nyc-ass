import unittest
import os
import sys
from unittest.mock import patch

sys.path.append(os.path.join(os.path.dirname(__file__), '..', '..', 'utils'))
from config import (  # noqa: E402
    AzureConfig, S3Config, GlueConfig, TableConfig,
    DataQualityConfig, PipelineConfig, load_config
)


class TestAzureConfig(unittest.TestCase):

    def test_default_values(self):
        config = AzureConfig()
        self.assertEqual(config.storage_account, "azureopendatastorage")
        self.assertEqual(config.container, "nyctlc")
        self.assertEqual(config.path, "yellow")
        self.assertEqual(config.sas_token, "r")

    def test_custom_values(self):
        config = AzureConfig(
            storage_account="custom_account",
            container="custom_container",
            path="green",
            sas_token="custom_token"
        )
        self.assertEqual(config.storage_account, "custom_account")
        self.assertEqual(config.container, "custom_container")
        self.assertEqual(config.path, "green")
        self.assertEqual(config.sas_token, "custom_token")


class TestS3Config(unittest.TestCase):

    def test_from_bucket(self):
        config = S3Config.from_bucket("my-bucket")
        self.assertEqual(config.bucket_name, "my-bucket")
        self.assertEqual(config.bronze_path, "s3://my-bucket/bronze")
        self.assertEqual(config.silver_path, "s3://my-bucket/silver")
        self.assertEqual(config.gold_path, "s3://my-bucket/gold")
        self.assertEqual(config.scripts_path, "s3://my-bucket/scripts")

    def test_direct_init(self):
        config = S3Config(
            bucket_name="b",
            bronze_path="bp",
            silver_path="sp",
            gold_path="gp",
            scripts_path="scp"
        )
        self.assertEqual(config.bucket_name, "b")
        self.assertEqual(config.bronze_path, "bp")


class TestGlueConfig(unittest.TestCase):

    def test_defaults(self):
        config = GlueConfig()
        self.assertEqual(config.job_name, "nyc-taxi-etl-job")
        self.assertEqual(config.worker_type, "G.1X")
        self.assertEqual(config.number_of_workers, 10)
        self.assertEqual(config.timeout_minutes, 2880)
        self.assertEqual(config.max_retries, 2)
        self.assertEqual(config.glue_version, "4.0")


class TestTableConfig(unittest.TestCase):

    def test_defaults(self):
        config = TableConfig()
        self.assertEqual(config.bronze_table, "bronze_nyc_taxi_trips")
        self.assertEqual(config.silver_table, "silver_nyc_taxi_trips")
        self.assertEqual(config.gold_table, "gold_monthly_metrics")


class TestDataQualityConfig(unittest.TestCase):

    def test_defaults(self):
        config = DataQualityConfig()
        self.assertTrue(config.enable_quality_checks)
        self.assertEqual(config.null_threshold_percentage, 50.0)
        self.assertEqual(config.duplicate_threshold_percentage, 10.0)
        self.assertTrue(config.range_check_enabled)
        self.assertTrue(config.date_validation_enabled)


class TestPipelineConfig(unittest.TestCase):

    @patch.dict(os.environ, {
        "S3_BUCKET_NAME": "test-bucket",
        "ENVIRONMENT": "staging",
        "AWS_REGION": "eu-west-1"
    })
    def test_env_override(self):
        config = PipelineConfig()
        self.assertEqual(config.s3.bucket_name, "test-bucket")
        self.assertEqual(config.environment, "staging")
        self.assertEqual(config.region, "eu-west-1")

    @patch.dict(os.environ, {}, clear=True)
    def test_default_env(self):
        config = PipelineConfig()
        self.assertEqual(config.s3.bucket_name, "nyc-taxi-data-pipeline")
        self.assertEqual(config.environment, "dev")
        self.assertEqual(config.region, "us-east-1")

    @patch.dict(os.environ, {
        "S3_BUCKET_NAME": "test-bucket",
        "AWS_REGION": "us-east-1"
    })
    def test_get_job_arguments(self):
        config = PipelineConfig()
        args = config.get_job_arguments()
        self.assertIn("--job-language", args)
        self.assertEqual(args["--job-language"], "python")
        self.assertIn("--S3_BUCKET", args)
        self.assertEqual(args["--S3_BUCKET"], "test-bucket")

    @patch.dict(os.environ, {
        "S3_BUCKET_NAME": "test-bucket",
        "AWS_REGION": "us-east-1"
    })
    def test_get_spark_config(self):
        config = PipelineConfig()
        spark_cfg = config.get_spark_config()
        self.assertIn("spark.sql.extensions", spark_cfg)
        self.assertIn("spark.sql.adaptive.enabled", spark_cfg)
        self.assertEqual(spark_cfg["spark.sql.adaptive.enabled"], "true")

    @patch.dict(os.environ, {"S3_BUCKET_NAME": "test-bucket"})
    def test_get_data_quality_thresholds(self):
        config = PipelineConfig()
        thresholds = config.get_data_quality_thresholds()
        self.assertEqual(thresholds["null_threshold"], 50.0)
        self.assertEqual(thresholds["duplicate_threshold"], 10.0)
        self.assertEqual(thresholds["min_fare_amount"], 0.0)
        self.assertEqual(thresholds["max_fare_amount"], 1000.0)
        self.assertEqual(thresholds["min_trip_distance"], 0.0)
        self.assertEqual(thresholds["max_trip_distance"], 100.0)
        self.assertEqual(thresholds["min_passenger_count"], 1)
        self.assertEqual(thresholds["max_passenger_count"], 10)
        self.assertEqual(thresholds["max_trip_duration_hours"], 24)

    @patch.dict(os.environ, {"S3_BUCKET_NAME": "test-bucket"})
    def test_get_table_schemas(self):
        config = PipelineConfig()
        schemas = config.get_table_schemas()
        self.assertIn("bronze", schemas)
        self.assertIn("silver", schemas)
        self.assertIn("vendorID", schemas["bronze"])
        self.assertIn("payment_type_clean", schemas["silver"])

    @patch.dict(os.environ, {
        "S3_BUCKET_NAME": "valid-bucket",
        "AWS_REGION": "us-east-1"
    })
    def test_validate_configuration_valid(self):
        config = PipelineConfig()
        self.assertTrue(config.validate_configuration())

    @patch.dict(os.environ, {
        "S3_BUCKET_NAME": "ab",
        "AWS_REGION": "us-east-1"
    })
    def test_validate_configuration_short_bucket(self):
        config = PipelineConfig()
        self.assertFalse(config.validate_configuration())

    @patch.dict(os.environ, {"S3_BUCKET_NAME": "valid-bucket"})
    def test_validate_configuration_bad_workers(self):
        config = PipelineConfig()
        config.glue.number_of_workers = 0
        self.assertFalse(config.validate_configuration())

    @patch.dict(os.environ, {"S3_BUCKET_NAME": "valid-bucket"})
    def test_validate_configuration_bad_timeout(self):
        config = PipelineConfig()
        config.glue.timeout_minutes = 5000
        self.assertFalse(config.validate_configuration())

    @patch.dict(os.environ, {
        "S3_BUCKET_NAME": "test-bucket",
        "ENVIRONMENT": "prod",
        "AWS_REGION": "ap-southeast-1"
    })
    def test_to_dict(self):
        config = PipelineConfig()
        d = config.to_dict()
        self.assertEqual(d["environment"], "prod")
        self.assertEqual(d["region"], "ap-southeast-1")
        self.assertEqual(d["s3"]["bucket_name"], "test-bucket")
        self.assertEqual(d["azure"]["storage_account"], "azureopendatastorage")
        self.assertEqual(d["glue"]["job_name"], "nyc-taxi-etl-job")
        self.assertEqual(d["tables"]["bronze_table"], "bronze_nyc_taxi_trips")

    @patch.dict(os.environ, {
        "S3_BUCKET_NAME": "valid-bucket",
        "AWS_REGION": "us-east-1"
    })
    def test_load_config(self):
        config = load_config()
        self.assertIsInstance(config, PipelineConfig)

    @patch.dict(os.environ, {
        "S3_BUCKET_NAME": "ab",
        "AWS_REGION": "us-east-1"
    })
    def test_load_config_invalid_raises(self):
        with self.assertRaises(ValueError):
            load_config()


if __name__ == '__main__':
    unittest.main()
