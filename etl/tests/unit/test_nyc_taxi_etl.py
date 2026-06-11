import unittest
import sys
import os
from unittest.mock import MagicMock, patch

# Stub out AWS Glue modules before importing the ETL module
for mod_name in [
    'awsglue', 'awsglue.context', 'awsglue.job', 'awsglue.utils'
]:
    sys.modules[mod_name] = MagicMock()

# Make getResolvedOptions raise so _get_s3_bucket_name falls through to env var
sys.modules['awsglue.utils'].getResolvedOptions.side_effect = Exception("no glue args")

sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..', '..'))

from pyspark.sql import SparkSession  # noqa: E402
from pyspark.sql.types import (  # noqa: E402
    StructType, StructField, StringType, DoubleType,
    IntegerType, TimestampType
)
from etl.jobs.nyc_taxi_etl import NYCTaxiETL  # noqa: E402


class TestNYCTaxiETLProcessing(unittest.TestCase):

    @classmethod
    def setUpClass(cls):
        cls.spark = SparkSession.builder \
            .appName("NYCTaxiETLTest") \
            .master("local[2]") \
            .config("spark.sql.adaptive.enabled", "false") \
            .getOrCreate()

        cls.glue_context = MagicMock()

        with patch.dict(os.environ, {"S3_BUCKET": "test-bucket"}):
            cls.etl = NYCTaxiETL(cls.spark, cls.glue_context)

    @classmethod
    def tearDownClass(cls):
        if cls.spark:
            cls.spark.stop()

    def _make_bronze_df(self, rows=None):
        schema = StructType([
            StructField("vendorID", StringType(), True),
            StructField("tpepPickupDateTime", TimestampType(), True),
            StructField("tpepDropoffDateTime", TimestampType(), True),
            StructField("passengerCount", IntegerType(), True),
            StructField("tripDistance", DoubleType(), True),
            StructField("puLocationId", StringType(), True),
            StructField("doLocationId", StringType(), True),
            StructField("rateCodeId", IntegerType(), True),
            StructField("storeAndFwdFlag", StringType(), True),
            StructField("paymentType", StringType(), True),
            StructField("fareAmount", DoubleType(), True),
            StructField("extra", DoubleType(), True),
            StructField("mtaTax", DoubleType(), True),
            StructField("improvementSurcharge", StringType(), True),
            StructField("tipAmount", DoubleType(), True),
            StructField("tollsAmount", DoubleType(), True),
            StructField("totalAmount", DoubleType(), True),
            StructField("puYear", IntegerType(), True),
            StructField("puMonth", IntegerType(), True),
            StructField("source_file", StringType(), True),
            StructField("ingestion_timestamp", TimestampType(), True),
            StructField("processing_date", StringType(), True),
        ])

        if rows is None:
            from datetime import datetime
            rows = [
                ("1", datetime(2025, 1, 15, 10, 0), datetime(2025, 1, 15, 10, 30),
                 2, 5.5, "100", "200", 1, "N", "1",
                 15.50, 1.0, 0.5, "0.3", 3.0, 0.0, 20.30, 2025, 1,
                 "azure", datetime(2025, 1, 15, 12, 0), "2025-01-15"),
                ("2", datetime(2025, 2, 10, 11, 0), datetime(2025, 2, 10, 11, 15),
                 1, 2.0, "101", "201", 1, "N", "2",
                 8.00, 0.0, 0.5, "0.3", 0.0, 0.0, 8.80, 2025, 2,
                 "azure", datetime(2025, 2, 10, 12, 0), "2025-02-10"),
                ("1", datetime(2025, 1, 20, 12, 0), datetime(2025, 1, 20, 12, 45),
                 3, 8.0, "102", "202", 1, "N", "1",
                 25.00, 1.0, 0.5, "0.3", 5.0, 2.0, 33.80, 2025, 1,
                 "azure", datetime(2025, 1, 20, 13, 0), "2025-01-20"),
            ]

        return self.spark.createDataFrame(rows, schema)

    # ---- validate_bronze_schema ----

    def test_validate_bronze_schema_all_columns_present(self):
        df = self._make_bronze_df()
        result = self.etl.validate_bronze_schema(df)
        self.assertEqual(result.count(), 3)
        self.assertIn("vendorID", result.columns)
        self.assertIn("totalAmount", result.columns)

    def test_validate_bronze_schema_adds_missing_columns(self):
        df = self._make_bronze_df().drop("rateCodeId").drop("storeAndFwdFlag")
        result = self.etl.validate_bronze_schema(df)
        self.assertIn("rateCodeId", result.columns)
        self.assertIn("storeAndFwdFlag", result.columns)

    # ---- process_silver_layer ----

    def test_silver_layer_filters_2025(self):
        df = self._make_bronze_df()
        silver = self.etl.process_silver_layer(df)
        years = [r["puYear"] for r in silver.select("puYear").distinct().collect()]
        self.assertTrue(all(y == 2025 for y in years))

    def test_silver_layer_adds_payment_type_clean(self):
        df = self._make_bronze_df()
        silver = self.etl.process_silver_layer(df)
        self.assertIn("payment_type_clean", silver.columns)
        values = [r["payment_type_clean"] for r in silver.select("payment_type_clean").collect()]
        valid = ("Credit Card", "Cash", "No Charge", "Dispute", "Unknown", "Voided Trip", None)
        self.assertTrue(all(v in valid for v in values))

    def test_silver_layer_adds_trip_duration(self):
        df = self._make_bronze_df()
        silver = self.etl.process_silver_layer(df)
        self.assertIn("trip_duration_minutes", silver.columns)
        durations = [r["trip_duration_minutes"] for r in silver.select("trip_duration_minutes").collect()]
        self.assertTrue(all(d > 0 for d in durations))

    def test_silver_layer_filters_invalid_fares(self):
        from datetime import datetime
        rows = [
            ("1", datetime(2025, 3, 1, 8, 0), datetime(2025, 3, 1, 8, 30),
             1, 3.0, "100", "200", 1, "N", "1",
             -5.0, 0.0, 0.5, "0.3", 0.0, 0.0, -5.0, 2025, 3,
             "azure", datetime(2025, 3, 1, 9, 0), "2025-03-01"),
        ]
        df = self._make_bronze_df(rows)
        silver = self.etl.process_silver_layer(df)
        self.assertEqual(silver.count(), 0)

    def test_silver_layer_filters_null_pickup(self):
        from datetime import datetime
        rows = [
            ("1", None, datetime(2025, 3, 1, 8, 30),
             1, 3.0, "100", "200", 1, "N", "1",
             10.0, 0.0, 0.5, "0.3", 0.0, 0.0, 10.0, 2025, 3,
             "azure", datetime(2025, 3, 1, 9, 0), "2025-03-01"),
        ]
        df = self._make_bronze_df(rows)
        silver = self.etl.process_silver_layer(df)
        self.assertEqual(silver.count(), 0)

    def test_silver_layer_deduplicates(self):
        from datetime import datetime
        row = ("1", datetime(2025, 4, 1, 9, 0), datetime(2025, 4, 1, 9, 30),
               2, 5.0, "100", "200", 1, "N", "1",
               15.0, 1.0, 0.5, "0.3", 3.0, 0.0, 19.50, 2025, 4,
               "azure", datetime(2025, 4, 1, 10, 0), "2025-04-01")
        rows = [row, row]
        df = self._make_bronze_df(rows)
        silver = self.etl.process_silver_layer(df)
        self.assertEqual(silver.count(), 1)

    # ---- process_gold_layer ----

    def test_gold_layer_aggregation(self):
        df = self._make_bronze_df()
        silver = self.etl.process_silver_layer(df)
        gold = self.etl.process_gold_layer(silver)
        self.assertIn("total_trips", gold.columns)
        self.assertIn("avg_trip_distance", gold.columns)
        self.assertIn("avg_fare_amount", gold.columns)
        self.assertGreater(gold.count(), 0)

    def test_gold_layer_monthly_granularity(self):
        df = self._make_bronze_df()
        silver = self.etl.process_silver_layer(df)
        gold = self.etl.process_gold_layer(silver)
        months = gold.select("puMonth").distinct().collect()
        month_vals = {r["puMonth"] for r in months}
        self.assertTrue(month_vals.issubset({1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12}))

    # ---- init / configuration ----

    @patch.dict(os.environ, {"S3_BUCKET": "env-bucket"})
    def test_s3_bucket_from_env(self):
        etl = NYCTaxiETL(self.spark, MagicMock())
        self.assertEqual(etl.s3_bucket, "env-bucket")

    def test_paths_derived_from_bucket(self):
        self.assertEqual(self.etl.bronze_path, "s3://test-bucket/bronze")
        self.assertEqual(self.etl.silver_path, "s3://test-bucket/silver")
        self.assertEqual(self.etl.gold_path, "s3://test-bucket/gold")

    def test_table_names(self):
        self.assertEqual(self.etl.bronze_table, "bronze_nyc_taxi_trips")
        self.assertEqual(self.etl.silver_table, "silver_nyc_taxi_trips")
        self.assertEqual(self.etl.gold_table, "gold_monthly_metrics")

    # ---- setup_azure_connection ----

    def test_setup_azure_connection_returns_path(self):
        result = self.etl.setup_azure_connection()
        self.assertIn("wasbs://", result)
        self.assertIn("azureopendatastorage", result)
        self.assertIn("yellow", result)


if __name__ == '__main__':
    unittest.main()
