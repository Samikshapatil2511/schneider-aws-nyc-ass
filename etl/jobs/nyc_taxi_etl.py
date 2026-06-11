#!/usr/bin/env python3

import sys
import logging
from datetime import datetime, timedelta
from typing import Dict, Any, Optional

from awsglue.context import GlueContext
from awsglue.job import Job
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from pyspark.sql import SparkSession, DataFrame
from pyspark.sql.functions import (
    col, lit, current_timestamp, year, month, dayofmonth,
    when, isnan, isnull, count, avg, sum as spark_sum,
    desc, row_number, expr, udf
)
from pyspark.sql.window import Window
from pyspark.sql.types import StructType, StructField, StringType, DoubleType, IntegerType, TimestampType

sys.path.append('/opt/python/lib/python3.9/site-packages')

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


class NYCTaxiETL:
    
    def __init__(self, spark: SparkSession, glue_context: GlueContext):
        self.spark = spark
        self.glue_context = glue_context
        self.job_start_time = datetime.now()
        
        self.azure_storage_account = "azureopendatastorage"
        self.azure_container = "nyctlc"
        self.azure_path = "yellow"
        self.azure_sas_token = self._get_azure_sas_token()
        
        self.s3_bucket = self._get_s3_bucket_name()
        self.bronze_path = f"s3://{self.s3_bucket}/bronze"
        self.silver_path = f"s3://{self.s3_bucket}/silver"
        self.gold_path = f"s3://{self.s3_bucket}/gold"
        
        self.bronze_table = "bronze_nyc_taxi_trips"
        self.silver_table = "silver_nyc_taxi_trips"
        self.gold_table = "gold_monthly_metrics"
        
        logger.info(f"Initialized NYC Taxi ETL with S3 bucket: {self.s3_bucket}")
    
    def _get_azure_sas_token(self) -> str:
        import os
        token = os.environ.get('AZURE_SAS_TOKEN', '')
        if not token:
            logger.warning("AZURE_SAS_TOKEN not set; using read-only default for Azure Open Datasets")
            return "r"
        return token

    def _get_s3_bucket_name(self) -> str:
        try:
            args = getResolvedOptions(sys.argv, ['JOB_NAME', 'S3_BUCKET'])
            return args['S3_BUCKET']
        except Exception:
            import os
            return os.environ.get('S3_BUCKET', 'nyc-taxi-data-pipeline')
    
    def setup_azure_connection(self) -> None:
        try:
            wasbs_path = f'wasbs://{self.azure_container}@{self.azure_storage_account}.blob.core.windows.net/{self.azure_path}'
            
            self.spark.conf.set(
                f'fs.azure.sas.{self.azure_container}.{self.azure_storage_account}.blob.core.windows.net',
                self.azure_sas_token
            )
            
            logger.info(f"Configured Azure connection: {wasbs_path}")
            return wasbs_path
            
        except Exception as e:
            logger.error(f"Failed to setup Azure connection: {str(e)}")
            raise
    
    def read_raw_data(self, wasbs_path: str) -> DataFrame:
        try:
            logger.info("Reading raw data from Azure Open Datasets...")
            
            df = self.spark.read.parquet(wasbs_path)
            
            df = df.withColumn("source_file", lit("azure_opendatasets"))
            df = df.withColumn("ingestion_timestamp", current_timestamp())
            df = df.withColumn("processing_date", current_timestamp().cast("date"))
            
            logger.info(f"Successfully read {df.count()} records from Azure")
            return df
            
        except Exception as e:
            logger.error(f"Failed to read raw data: {str(e)}")
            raise
    
    def validate_bronze_schema(self, df: DataFrame) -> DataFrame:
        try:
            expected_columns = [
                'vendorID', 'tpepPickupDateTime', 'tpepDropoffDateTime',
                'passengerCount', 'tripDistance', 'puLocationId', 'doLocationId',
                'rateCodeId', 'storeAndFwdFlag', 'paymentType', 'fareAmount',
                'extra', 'mtaTax', 'improvementSurcharge', 'tipAmount',
                'tollsAmount', 'totalAmount', 'puYear', 'puMonth'
            ]
            
            for col_name in expected_columns:
                if col_name not in df.columns:
                    logger.warning(f"Missing column {col_name}, adding with default value")
                    if col_name in ['vendorID', 'storeAndFwdFlag', 'paymentType']:
                        df = df.withColumn(col_name, lit(None).cast(StringType()))
                    elif col_name in ['puYear', 'puMonth', 'passengerCount', 'rateCodeId']:
                        df = df.withColumn(col_name, lit(None).cast(IntegerType()))
                    else:
                        df = df.withColumn(col_name, lit(None).cast(DoubleType()))
            
            df = df.select(
                col("vendorID").cast(StringType()),
                col("tpepPickupDateTime").cast(TimestampType()),
                col("tpepDropoffDateTime").cast(TimestampType()),
                col("passengerCount").cast(IntegerType()),
                col("tripDistance").cast(DoubleType()),
                col("puLocationId").cast(StringType()),
                col("doLocationId").cast(StringType()),
                col("rateCodeId").cast(IntegerType()),
                col("storeAndFwdFlag").cast(StringType()),
                col("paymentType").cast(StringType()),
                col("fareAmount").cast(DoubleType()),
                col("extra").cast(DoubleType()),
                col("mtaTax").cast(DoubleType()),
                col("improvementSurcharge").cast(StringType()),
                col("tipAmount").cast(DoubleType()),
                col("tollsAmount").cast(DoubleType()),
                col("totalAmount").cast(DoubleType()),
                col("puYear").cast(IntegerType()),
                col("puMonth").cast(IntegerType()),
                col("source_file"),
                col("ingestion_timestamp"),
                col("processing_date")
            )
            
            logger.info("Bronze schema validation completed")
            return df
            
        except Exception as e:
            logger.error(f"Failed to validate bronze schema: {str(e)}")
            raise
    
    def write_bronze_layer(self, df: DataFrame) -> None:
        try:
            logger.info("Writing data to bronze layer...")
            
            df.write \
                .format("iceberg") \
                .mode("append") \
                .option("write.metadata.delete-after-commit.enabled", "true") \
                .option("write.metadata.previous-versions-max", "1") \
                .saveAsTable(self.bronze_table)
            
            logger.info(f"Successfully wrote {df.count()} records to bronze layer")
            
        except Exception as e:
            logger.error(f"Failed to write bronze layer: {str(e)}")
            raise
    
    def process_silver_layer(self, df: DataFrame) -> DataFrame:
        try:
            logger.info("Processing silver layer...")
            
            silver_df = df.filter(
                col("tpepPickupDateTime").isNotNull() &
                col("tpepDropoffDateTime").isNotNull() &
                (col("tpepPickupDateTime") < col("tpepDropoffDateTime")) &
                (col("fareAmount").isNull() | (col("fareAmount") > 0)) &
                (col("totalAmount").isNull() | (col("totalAmount") > 0)) &
                (col("tripDistance").isNull() | (col("tripDistance") > 0)) &
                (col("passengerCount").isNull() | (col("passengerCount") > 0)) &
                (col("puYear") == 2025)
            )
            
            silver_df = silver_df.withColumn(
                "payment_type_clean",
                when(col("paymentType") == "1", "Credit Card")
                .when(col("paymentType") == "2", "Cash")
                .when(col("paymentType") == "3", "No Charge")
                .when(col("paymentType") == "4", "Dispute")
                .when(col("paymentType") == "5", "Unknown")
                .when(col("paymentType") == "6", "Voided Trip")
                .otherwise(col("paymentType"))
            )
            
            silver_df = silver_df.withColumn(
                "trip_duration_minutes",
                expr("(unix_timestamp(tpepDropoffDateTime) - unix_timestamp(tpepPickupDateTime)) / 60")
            )
            
            silver_df = silver_df.withColumn(
                "processing_timestamp", current_timestamp()
            )
            
            silver_df = silver_df.dropDuplicates([
                "vendorID", "tpepPickupDateTime", "tpepDropoffDateTime",
                "puLocationId", "doLocationId", "fareAmount"
            ])
            
            logger.info(f"Silver layer processing completed. {silver_df.count()} records after cleaning")
            return silver_df
            
        except Exception as e:
            logger.error(f"Failed to process silver layer: {str(e)}")
            raise
    
    def write_silver_layer(self, df: DataFrame) -> None:
        try:
            logger.info("Writing data to silver layer...")
            
            df.write \
                .format("iceberg") \
                .mode("append") \
                .option("write.metadata.delete-after-commit.enabled", "true") \
                .option("write.metadata.previous-versions-max", "1") \
                .saveAsTable(self.silver_table)
            
            logger.info(f"Successfully wrote {df.count()} records to silver layer")
            
        except Exception as e:
            logger.error(f"Failed to write silver layer: {str(e)}")
            raise
    
    def process_gold_layer(self, df: DataFrame) -> DataFrame:
        try:
            logger.info("Processing gold layer...")
            
            gold_df = df.groupBy("puYear", "puMonth") \
                .agg(
                    count("*").alias("total_trips"),
                    avg("tripDistance").alias("avg_trip_distance"),
                    avg("fareAmount").alias("avg_fare_amount"),
                    spark_sum("tipAmount").alias("total_tips"),
                    avg("tipAmount").alias("avg_tips_per_trip"),
                    avg("passengerCount").alias("avg_passenger_count"),
                    avg("totalAmount").alias("avg_total_amount")
                )
            
            payment_distribution = df.groupBy("puYear", "puMonth", "payment_type_clean") \
                .agg(count("*").alias("payment_count")) \
                .groupBy("puYear", "puMonth") \
                .pivot("payment_type_clean") \
                .agg(spark_sum("payment_count"))
            
            top_pickup = df.groupBy("puYear", "puMonth", "puLocationId") \
                .agg(count("*").alias("pickup_count")) \
                .withColumn("rank", row_number().over(
                    Window.partitionBy("puYear", "puMonth").orderBy(desc("pickup_count"))
                )) \
                .filter(col("rank") <= 10) \
                .groupBy("puYear", "puMonth") \
                .agg(
                    expr("collect_list(struct(puLocationId, pickup_count)) as top_pickup_locations")
                )
            
            top_dropoff = df.groupBy("puYear", "puMonth", "doLocationId") \
                .agg(count("*").alias("dropoff_count")) \
                .withColumn("rank", row_number().over(
                    Window.partitionBy("puYear", "puMonth").orderBy(desc("dropoff_count"))
                )) \
                .filter(col("rank") <= 10) \
                .groupBy("puYear", "puMonth") \
                .agg(
                    expr("collect_list(struct(doLocationId, dropoff_count)) as top_dropoff_locations")
                )
            
            vendor_metrics = df.groupBy("puYear", "puMonth", "vendorID") \
                .agg(
                    count("*").alias("vendor_trips"),
                    avg("totalAmount").alias("vendor_avg_total_amount"),
                    avg("tripDistance").alias("vendor_avg_distance")
                )
            
            final_gold_df = gold_df \
                .join(payment_distribution, ["puYear", "puMonth"], "left") \
                .join(top_pickup, ["puYear", "puMonth"], "left") \
                .join(top_dropoff, ["puYear", "puMonth"], "left") \
                .withColumn("processing_timestamp", current_timestamp())
            
            logger.info(f"Gold layer processing completed. {final_gold_df.count()} monthly records generated")
            return final_gold_df
            
        except Exception as e:
            logger.error(f"Failed to process gold layer: {str(e)}")
            raise
    
    def write_gold_layer(self, df: DataFrame) -> None:
        try:
            logger.info("Writing data to gold layer...")
            
            df.write \
                .format("iceberg") \
                .mode("overwrite") \
                .option("write.metadata.delete-after-commit.enabled", "true") \
                .option("write.metadata.previous-versions-max", "1") \
                .saveAsTable(self.gold_table)
            
            logger.info(f"Successfully wrote {df.count()} records to gold layer")
            
        except Exception as e:
            logger.error(f"Failed to write gold layer: {str(e)}")
            raise
    
    def run_pipeline(self) -> None:
        try:
            logger.info("Starting NYC Taxi ETL Pipeline...")
            
            wasbs_path = self.setup_azure_connection()
            
            logger.info("=== BRONZE LAYER ===")
            raw_df = self.read_raw_data(wasbs_path)
            bronze_df = self.validate_bronze_schema(raw_df)
            self.write_bronze_layer(bronze_df)
            
            logger.info("=== SILVER LAYER ===")
            silver_df = self.process_silver_layer(bronze_df)
            self.write_silver_layer(silver_df)
            
            logger.info("=== GOLD LAYER ===")
            gold_df = self.process_gold_layer(silver_df)
            self.write_gold_layer(gold_df)
            
            job_end_time = datetime.now()
            duration = job_end_time - self.job_start_time
            
            logger.info(f"Pipeline completed successfully in {duration}")
            logger.info("=== PIPELINE SUMMARY ===")
            logger.info(f"Bronze records: {bronze_df.count()}")
            logger.info(f"Silver records: {silver_df.count()}")
            logger.info(f"Gold monthly records: {gold_df.count()}")
            
        except Exception as e:
            logger.error(f"Pipeline failed: {str(e)}")
            raise


def main():
    try:
        args = getResolvedOptions(sys.argv, ['JOB_NAME'])
        sc = SparkContext()
        glue_context = GlueContext(sc)
        spark = glue_context.spark_session
        job = Job(glue_context)
        job.init(args['JOB_NAME'], args)
        
        etl_pipeline = NYCTaxiETL(spark, glue_context)
        etl_pipeline.run_pipeline()
        
        job.commit()
        
    except Exception as e:
        logger.error(f"Job failed: {str(e)}")
        raise


if __name__ == "__main__":
    main() 