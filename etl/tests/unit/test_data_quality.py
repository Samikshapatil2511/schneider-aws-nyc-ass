import unittest
from unittest.mock import Mock, patch
import pandas as pd
from pyspark.sql import SparkSession
from pyspark.sql.types import StructType, StructField, StringType, DoubleType, IntegerType, TimestampType

import sys
import os
sys.path.append(os.path.join(os.path.dirname(__file__), '..', '..', 'utils'))
from data_quality import DataQualityChecker


class TestDataQualityChecker(unittest.TestCase):
    
    @classmethod
    def setUpClass(cls):
        cls.spark = SparkSession.builder \
            .appName("DataQualityTest") \
            .master("local[2]") \
            .config("spark.sql.adaptive.enabled", "false") \
            .getOrCreate()
        
        cls.quality_checker = DataQualityChecker(cls.spark)
    
    @classmethod
    def tearDownClass(cls):
        if cls.spark:
            cls.spark.stop()
    
    def setUp(self):
        self.sample_data = [
            ("1", "2025-01-01 10:00:00", "2025-01-01 10:30:00", 2, 5.5, "100", "200", 1, "N", "1", 15.50, 1.0, 0.5, "0.3", 3.0, 0.0, 20.30, 2025, 1),
            ("2", "2025-01-01 11:00:00", "2025-01-01 11:15:00", 1, 2.0, "101", "201", 1, "N", "2", 8.00, 0.0, 0.5, "0.3", 0.0, 0.0, 8.80, 2025, 1),
            ("1", "2025-01-01 12:00:00", "2025-01-01 12:45:00", 3, 8.0, "102", "202", 1, "N", "1", 25.00, 1.0, 0.5, "0.3", 5.0, 2.0, 33.80, 2025, 1),
            (None, "2025-01-01 13:00:00", "2025-01-01 13:10:00", None, 1.5, "103", "203", 1, "N", "1", 5.00, 0.0, 0.5, "0.3", 1.0, 0.0, 6.80, 2025, 1),
            ("2", None, "2025-01-01 14:00:00", 1, 3.0, "104", "204", 1, "N", "2", 12.00, 0.0, 0.5, "0.3", 0.0, 0.0, 12.80, 2025, 1),
        ]
        
        self.schema = StructType([
            StructField("vendorID", StringType(), True),
            StructField("tpepPickupDateTime", StringType(), True),
            StructField("tpepDropoffDateTime", StringType(), True),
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
        ])
        
        self.test_df = self.spark.createDataFrame(self.sample_data, self.schema)
    
    def test_check_null_values(self):
        null_counts = self.quality_checker.check_null_values(
            self.test_df, 
            ['vendorID', 'passengerCount', 'fareAmount']
        )
        
        self.assertIn('vendorID', null_counts)
        self.assertIn('passengerCount', null_counts)
        self.assertIn('fareAmount', null_counts)
        self.assertEqual(null_counts['vendorID'], 1)
        self.assertEqual(null_counts['passengerCount'], 1)
        self.assertEqual(null_counts['fareAmount'], 0)
        
        null_counts = self.quality_checker.check_null_values(
            self.test_df, 
            ['non_existent_column']
        )
        self.assertEqual(null_counts['non_existent_column'], 0)
    
    def test_check_duplicates(self):
        duplicate_count = self.quality_checker.check_duplicates(
            self.test_df, 
            ['vendorID', 'puLocationId']
        )
        
        self.assertGreaterEqual(duplicate_count, 0)
        
        duplicate_count = self.quality_checker.check_duplicates(
            self.test_df, 
            ['vendorID', 'tpepPickupDateTime', 'puLocationId', 'doLocationId']
        )
        
        self.assertEqual(duplicate_count, 0)
    
    def test_check_data_range(self):
        range_result = self.quality_checker.check_data_range(
            self.test_df, 
            'fareAmount', 
            0.0, 
            50.0
        )
        
        self.assertIn('out_of_range', range_result)
        self.assertIn('total', range_result)
        self.assertIn('percentage', range_result)
        self.assertEqual(range_result['total'], 5)
        
        range_result = self.quality_checker.check_data_range(
            self.test_df, 
            'non_existent_column', 
            0.0, 
            100.0
        )
        
        self.assertEqual(range_result['out_of_range'], 0)
        self.assertEqual(range_result['total'], 0)
    
    def test_check_date_validity(self):
        date_result = self.quality_checker.check_date_validity(
            self.test_df, 
            'tpepPickupDateTime'
        )
        
        self.assertIn('invalid_dates', date_result)
        self.assertIn('total', date_result)
        self.assertIn('percentage', date_result)
        self.assertEqual(date_result['total'], 5)
        
        date_result = self.quality_checker.check_date_validity(
            self.test_df, 
            'non_existent_date_column'
        )
        
        self.assertEqual(date_result['invalid_dates'], 0)
        self.assertEqual(date_result['total'], 0)
    
    def test_check_payment_type_distribution(self):
        payment_distribution = self.quality_checker.check_payment_type_distribution(
            self.test_df, 
            'paymentType'
        )
        
        self.assertIn('1', payment_distribution)
        self.assertIn('2', payment_distribution)
        self.assertGreater(payment_distribution['1'], 0)
        self.assertGreater(payment_distribution['2'], 0)
        
        payment_distribution = self.quality_checker.check_payment_type_distribution(
            self.test_df, 
            'non_existent_payment_column'
        )
        
        self.assertEqual(payment_distribution, {})
    
    def test_check_trip_duration_validity(self):
        duration_result = self.quality_checker.check_trip_duration_validity(
            self.test_df, 
            'tpepPickupDateTime', 
            'tpepDropoffDateTime'
        )
        
        self.assertIn('invalid_durations', duration_result)
        self.assertIn('long_trips', duration_result)
        self.assertIn('total', duration_result)
        self.assertEqual(duration_result['total'], 5)
        
        duration_result = self.quality_checker.check_trip_duration_validity(
            self.test_df, 
            'non_existent_pickup', 
            'non_existent_dropoff'
        )
        
        self.assertEqual(duration_result['invalid_durations'], 0)
        self.assertEqual(duration_result['total'], 0)
    
    def test_run_comprehensive_checks(self):
        results = self.quality_checker.run_comprehensive_checks(
            self.test_df, 
            'test_table'
        )
        
        expected_keys = [
            'table_name', 'total_records', 'null_checks', 'duplicate_checks',
            'range_checks', 'date_checks', 'payment_checks', 'duration_checks'
        ]
        
        for key in expected_keys:
            self.assertIn(key, results)
        
        self.assertEqual(results['table_name'], 'test_table')
        self.assertEqual(results['total_records'], 5)
        self.assertIsInstance(results['null_checks'], dict)
        self.assertIsInstance(results['duplicate_checks'], dict)
        self.assertIsInstance(results['range_checks'], dict)
        self.assertIsInstance(results['date_checks'], dict)
        self.assertIsInstance(results['payment_checks'], dict)
        self.assertIsInstance(results['duration_checks'], dict)
    
    def test_generate_quality_report(self):
        results = self.quality_checker.run_comprehensive_checks(
            self.test_df, 
            'test_table'
        )
        
        report = self.quality_checker.generate_quality_report(results)
        
        self.assertIsInstance(report, str)
        self.assertIn('DATA QUALITY REPORT', report)
        self.assertIn('test_table', report)
        self.assertIn('Total Records: 5', report)
        self.assertIn('NULL VALUE CHECKS', report)
        self.assertIn('DUPLICATE CHECKS', report)
        self.assertIn('RANGE CHECKS', report)
        self.assertIn('DATE VALIDITY', report)
        self.assertIn('TRIP DURATION', report)


class TestDataQualityCheckerEdgeCases(unittest.TestCase):
    
    @classmethod
    def setUpClass(cls):
        cls.spark = SparkSession.builder \
            .appName("DataQualityEdgeCaseTest") \
            .master("local[2]") \
            .config("spark.sql.adaptive.enabled", "false") \
            .getOrCreate()
        
        cls.quality_checker = DataQualityChecker(cls.spark)
    
    @classmethod
    def tearDownClass(cls):
        if cls.spark:
            cls.spark.stop()
    
    def test_empty_dataframe(self):
        empty_df = self.spark.createDataFrame([], self.quality_checker.spark.createDataFrame([]).schema)
        
        null_counts = self.quality_checker.check_null_values(empty_df, ['column1'])
        self.assertEqual(null_counts['column1'], 0)
        
        duplicate_count = self.quality_checker.check_duplicates(empty_df, ['column1'])
        self.assertEqual(duplicate_count, 0)
        
        range_result = self.quality_checker.check_data_range(empty_df, 'column1', 0, 100)
        self.assertEqual(range_result['total'], 0)
        
        results = self.quality_checker.run_comprehensive_checks(empty_df, 'empty_table')
        self.assertEqual(results['total_records'], 0)
    
    def test_all_null_dataframe(self):
        null_data = [(None, None, None, None, None)]
        schema = StructType([
            StructField("col1", StringType(), True),
            StructField("col2", IntegerType(), True),
            StructField("col3", DoubleType(), True),
            StructField("col4", StringType(), True),
            StructField("col5", IntegerType(), True),
        ])
        
        null_df = self.spark.createDataFrame(null_data, schema)
        
        null_counts = self.quality_checker.check_null_values(null_df, ['col1', 'col2', 'col3'])
        self.assertEqual(null_counts['col1'], 1)
        self.assertEqual(null_counts['col2'], 1)
        self.assertEqual(null_counts['col3'], 1)


if __name__ == '__main__':
    unittest.main() 