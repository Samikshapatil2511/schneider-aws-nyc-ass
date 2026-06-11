import logging
from typing import Dict, List, Any, Optional
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.functions import col, count, isnull, isnan, when, expr

logger = logging.getLogger(__name__)


class DataQualityChecker:
    
    def __init__(self, spark: SparkSession):
        self.spark = spark
    
    def check_null_values(self, df: DataFrame, columns: List[str]) -> Dict[str, int]:
        null_counts = {}
        
        for column in columns:
            if column in df.columns:
                null_count = df.filter(col(column).isNull()).count()
                null_counts[column] = null_count
                logger.info(f"Null values in {column}: {null_count}")
            else:
                logger.warning(f"Column {column} not found in DataFrame")
                null_counts[column] = 0
        
        return null_counts
    
    def check_duplicates(self, df: DataFrame, key_columns: List[str]) -> int:
        total_count = df.count()
        distinct_count = df.dropDuplicates(key_columns).count()
        duplicate_count = total_count - distinct_count
        
        logger.info(f"Duplicate records based on {key_columns}: {duplicate_count}")
        return duplicate_count
    
    def check_data_range(self, df: DataFrame, column: str, min_val: float, max_val: float) -> Dict[str, int]:
        if column not in df.columns:
            logger.warning(f"Column {column} not found in DataFrame")
            return {"out_of_range": 0, "total": 0}
        
        total_count = df.count()
        out_of_range_count = df.filter(
            (col(column) < min_val) | (col(column) > max_val)
        ).count()
        
        logger.info(f"Records outside range [{min_val}, {max_val}] in {column}: {out_of_range_count}")
        
        return {
            "out_of_range": out_of_range_count,
            "total": total_count,
            "percentage": (out_of_range_count / total_count * 100) if total_count > 0 else 0
        }
    
    def check_date_validity(self, df: DataFrame, date_column: str) -> Dict[str, int]:
        if date_column not in df.columns:
            logger.warning(f"Column {date_column} not found in DataFrame")
            return {"invalid_dates": 0, "total": 0}
        
        total_count = df.count()
        invalid_count = df.filter(
            col(date_column).isNull() | 
            (col(date_column) < "2009-01-01") | 
            (col(date_column) > "2030-12-31")
        ).count()
        
        logger.info(f"Invalid dates in {date_column}: {invalid_count}")
        
        return {
            "invalid_dates": invalid_count,
            "total": total_count,
            "percentage": (invalid_count / total_count * 100) if total_count > 0 else 0
        }
    
    def check_payment_type_distribution(self, df: DataFrame, payment_column: str) -> Dict[str, int]:
        if payment_column not in df.columns:
            logger.warning(f"Column {payment_column} not found in DataFrame")
            return {}
        
        payment_distribution = df.groupBy(payment_column).count().collect()
        distribution = {row[payment_column]: row['count'] for row in payment_distribution}
        
        logger.info(f"Payment type distribution: {distribution}")
        return distribution
    
    def check_trip_duration_validity(self, df: DataFrame, pickup_col: str, dropoff_col: str) -> Dict[str, int]:
        if pickup_col not in df.columns or dropoff_col not in df.columns:
            logger.warning(f"Pickup or dropoff column not found in DataFrame")
            return {"invalid_durations": 0, "total": 0}
        
        total_count = df.count()
        
        invalid_duration_count = df.filter(
            (col(dropoff_col) <= col(pickup_col)) |
            (col(dropoff_col).isNull()) |
            (col(pickup_col).isNull())
        ).count()
        
        long_trip_count = df.filter(
            expr(f"unix_timestamp({dropoff_col}) - unix_timestamp({pickup_col}) > 86400")
        ).count()
        
        logger.info(f"Invalid trip durations: {invalid_duration_count}")
        logger.info(f"Long trips (>24h): {long_trip_count}")
        
        return {
            "invalid_durations": invalid_duration_count,
            "long_trips": long_trip_count,
            "total": total_count
        }
    
    def run_comprehensive_checks(self, df: DataFrame, table_name: str) -> Dict[str, Any]:
        logger.info(f"Running comprehensive data quality checks for {table_name}")
        
        results = {
            "table_name": table_name,
            "total_records": df.count(),
            "null_checks": {},
            "duplicate_checks": {},
            "range_checks": {},
            "date_checks": {},
            "payment_checks": {},
            "duration_checks": {},
            "errors": []
        }
        
        try:
            numeric_columns = ['fareAmount', 'totalAmount', 'tipAmount', 'tripDistance', 'passengerCount']
            results["null_checks"] = self.check_null_values(df, numeric_columns)
        except Exception as e:
            logger.error(f"Null value check failed for {table_name}: {e}")
            results["errors"].append(f"null_checks: {e}")
        
        try:
            key_columns = ['vendorID', 'tpepPickupDateTime', 'tpepDropoffDateTime', 'puLocationId', 'doLocationId']
            results["duplicate_checks"]["duplicate_count"] = self.check_duplicates(df, key_columns)
        except Exception as e:
            logger.error(f"Duplicate check failed for {table_name}: {e}")
            results["errors"].append(f"duplicate_checks: {e}")
        
        try:
            results["range_checks"]["fare_amount"] = self.check_data_range(df, 'fareAmount', 0, 1000)
            results["range_checks"]["trip_distance"] = self.check_data_range(df, 'tripDistance', 0, 100)
            results["range_checks"]["passenger_count"] = self.check_data_range(df, 'passengerCount', 1, 10)
        except Exception as e:
            logger.error(f"Range check failed for {table_name}: {e}")
            results["errors"].append(f"range_checks: {e}")
        
        try:
            results["date_checks"]["pickup_date"] = self.check_date_validity(df, 'tpepPickupDateTime')
            results["date_checks"]["dropoff_date"] = self.check_date_validity(df, 'tpepDropoffDateTime')
        except Exception as e:
            logger.error(f"Date validity check failed for {table_name}: {e}")
            results["errors"].append(f"date_checks: {e}")
        
        try:
            results["payment_checks"] = self.check_payment_type_distribution(df, 'paymentType')
        except Exception as e:
            logger.error(f"Payment type check failed for {table_name}: {e}")
            results["errors"].append(f"payment_checks: {e}")
        
        try:
            results["duration_checks"] = self.check_trip_duration_validity(df, 'tpepPickupDateTime', 'tpepDropoffDateTime')
        except Exception as e:
            logger.error(f"Duration check failed for {table_name}: {e}")
            results["errors"].append(f"duration_checks: {e}")
        
        if results["errors"]:
            logger.warning(f"Data quality checks for {table_name} completed with {len(results['errors'])} error(s)")
        else:
            logger.info(f"Data quality checks completed successfully for {table_name}")
        
        return results
    
    def generate_quality_report(self, results: Dict[str, Any]) -> str:
        report = f"""
        ========================================
        DATA QUALITY REPORT: {results['table_name']}
        ========================================
        
        Total Records: {results['total_records']:,}
        
        NULL VALUE CHECKS:
        """
        
        for column, null_count in results['null_checks'].items():
            percentage = (null_count / results['total_records'] * 100) if results['total_records'] > 0 else 0
            report += f"  {column}: {null_count:,} ({percentage:.2f}%)\n"
        
        if results.get('duplicate_checks') and 'duplicate_count' in results['duplicate_checks']:
            report += f"""
        DUPLICATE CHECKS:
          Duplicate records: {results['duplicate_checks']['duplicate_count']:,}
        """
        else:
            report += "\n        DUPLICATE CHECKS: skipped (error)\n"
        
        report += "\n        RANGE CHECKS:\n"
        
        for check_name, check_result in results['range_checks'].items():
            if isinstance(check_result, dict):
                report += f"  {check_name}: {check_result['out_of_range']:,} out of range ({check_result['percentage']:.2f}%)\n"
        
        pickup_dates = results.get('date_checks', {}).get('pickup_date', {})
        dropoff_dates = results.get('date_checks', {}).get('dropoff_date', {})
        report += f"""
        DATE VALIDITY:
          Invalid pickup dates: {pickup_dates.get('invalid_dates', 'N/A')}
          Invalid dropoff dates: {dropoff_dates.get('invalid_dates', 'N/A')}
        """
        
        duration = results.get('duration_checks', {})
        report += f"""
        TRIP DURATION:
          Invalid durations: {duration.get('invalid_durations', 'N/A')}
          Long trips (>24h): {duration.get('long_trips', 'N/A')}
        """
        
        errors = results.get('errors', [])
        if errors:
            report += f"""
        ERRORS ({len(errors)}):
"""
            for error in errors:
                report += f"          - {error}\n"
        
        report += "\n        ========================================\n"
        
        return report 