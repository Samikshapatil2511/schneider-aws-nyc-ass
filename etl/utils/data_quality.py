import logging
from typing import Dict, List, Any
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.functions import col, expr

logger = logging.getLogger(__name__)


def _column_exists(df: DataFrame, column: str) -> bool:
    """Check if a column exists in the DataFrame, logging a warning if not."""
    if column in df.columns:
        return True
    logger.warning(f"Column {column} not found in DataFrame")
    return False


class DataQualityChecker:

    def __init__(self, spark: SparkSession):
        self.spark = spark

    def check_null_values(
        self, df: DataFrame, columns: List[str]
    ) -> Dict[str, int]:
        null_counts = {}

        for column in columns:
            if _column_exists(df, column):
                null_count = df.filter(col(column).isNull()).count()
                null_counts[column] = null_count
                logger.info(f"Null values in {column}: {null_count}")
            else:
                null_counts[column] = 0

        return null_counts

    def check_duplicates(
        self, df: DataFrame, key_columns: List[str]
    ) -> int:
        total_count = df.count()
        distinct_count = df.dropDuplicates(key_columns).count()
        duplicate_count = total_count - distinct_count

        logger.info(
            f"Duplicate records based on {key_columns}: {duplicate_count}"
        )
        return duplicate_count

    def check_data_range(
        self,
        df: DataFrame,
        column: str,
        min_val: float,
        max_val: float,
    ) -> Dict[str, int]:
        if not _column_exists(df, column):
            return {"out_of_range": 0, "total": 0}

        total_count = df.count()
        out_of_range_count = df.filter(
            (col(column) < min_val) | (col(column) > max_val)
        ).count()

        logger.info(
            f"Records outside range [{min_val}, {max_val}] "
            f"in {column}: {out_of_range_count}"
        )

        return {
            "out_of_range": out_of_range_count,
            "total": total_count,
            "percentage": (
                (out_of_range_count / total_count * 100)
                if total_count > 0
                else 0
            ),
        }

    def check_date_validity(
        self, df: DataFrame, date_column: str
    ) -> Dict[str, int]:
        if not _column_exists(df, date_column):
            return {"invalid_dates": 0, "total": 0}

        total_count = df.count()
        invalid_count = df.filter(
            col(date_column).isNull()
            | (col(date_column) < "2009-01-01")
            | (col(date_column) > "2030-12-31")
        ).count()

        logger.info(f"Invalid dates in {date_column}: {invalid_count}")

        return {
            "invalid_dates": invalid_count,
            "total": total_count,
            "percentage": (
                (invalid_count / total_count * 100) if total_count > 0 else 0
            ),
        }

    def check_payment_type_distribution(
        self, df: DataFrame, payment_column: str
    ) -> Dict[str, int]:
        if not _column_exists(df, payment_column):
            return {}

        payment_distribution = (
            df.groupBy(payment_column).count().collect()
        )
        distribution = {
            row[payment_column]: row['count'] for row in payment_distribution
        }

        logger.info(f"Payment type distribution: {distribution}")
        return distribution

    def check_trip_duration_validity(
        self, df: DataFrame, pickup_col: str, dropoff_col: str
    ) -> Dict[str, int]:
        if not _column_exists(df, pickup_col) or not _column_exists(
            df, dropoff_col
        ):
            return {"invalid_durations": 0, "total": 0}

        total_count = df.count()

        invalid_duration_count = df.filter(
            (col(dropoff_col) <= col(pickup_col))
            | (col(dropoff_col).isNull())
            | (col(pickup_col).isNull())
        ).count()

        long_trip_count = df.filter(
            expr(
                f"unix_timestamp({dropoff_col})"
                f" - unix_timestamp({pickup_col}) > 86400"
            )
        ).count()

        logger.info(f"Invalid trip durations: {invalid_duration_count}")
        logger.info(f"Long trips (>24h): {long_trip_count}")

        return {
            "invalid_durations": invalid_duration_count,
            "long_trips": long_trip_count,
            "total": total_count
        }

    def run_comprehensive_checks(
        self, df: DataFrame, table_name: str
    ) -> Dict[str, Any]:
        logger.info(
            f"Running comprehensive data quality checks for {table_name}"
        )

        results = {
            "table_name": table_name,
            "total_records": df.count(),
            "null_checks": {},
            "duplicate_checks": {},
            "range_checks": {},
            "date_checks": {},
            "payment_checks": {},
            "duration_checks": {}
        }

        numeric_columns = [
            'fareAmount', 'totalAmount', 'tipAmount',
            'tripDistance', 'passengerCount',
        ]
        results["null_checks"] = self.check_null_values(df, numeric_columns)

        key_columns = [
            'vendorID', 'tpepPickupDateTime', 'tpepDropoffDateTime',
            'puLocationId', 'doLocationId',
        ]
        results["duplicate_checks"]["duplicate_count"] = self.check_duplicates(
            df, key_columns
        )

        results["range_checks"]["fare_amount"] = self.check_data_range(
            df, 'fareAmount', 0, 1000
        )
        results["range_checks"]["trip_distance"] = self.check_data_range(
            df, 'tripDistance', 0, 100
        )
        results["range_checks"]["passenger_count"] = self.check_data_range(
            df, 'passengerCount', 1, 10
        )

        results["date_checks"]["pickup_date"] = self.check_date_validity(
            df, 'tpepPickupDateTime'
        )
        results["date_checks"]["dropoff_date"] = self.check_date_validity(
            df, 'tpepDropoffDateTime'
        )

        results["payment_checks"] = (
            self.check_payment_type_distribution(df, 'paymentType')
        )

        results["duration_checks"] = self.check_trip_duration_validity(
            df, 'tpepPickupDateTime', 'tpepDropoffDateTime'
        )

        logger.info(f"Data quality checks completed for {table_name}")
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
            percentage = (
                (null_count / results['total_records'] * 100)
                if results['total_records'] > 0
                else 0
            )
            report += f"  {column}: {null_count:,} ({percentage:.2f}%)\n"

        report += f"""
        DUPLICATE CHECKS:
          Duplicate records: {results['duplicate_checks']['duplicate_count']:,}

        RANGE CHECKS:
        """

        for check_name, check_result in results['range_checks'].items():
            if isinstance(check_result, dict):
                report += (
                    f"  {check_name}: {check_result['out_of_range']:,} "
                    f"out of range ({check_result['percentage']:.2f}%)\n"
                )

        report += f"""
        DATE VALIDITY:
          Invalid pickup dates: \
{results['date_checks']['pickup_date']['invalid_dates']:,}
          Invalid dropoff dates: \
{results['date_checks']['dropoff_date']['invalid_dates']:,}

        TRIP DURATION:
          Invalid durations: \
{results['duration_checks']['invalid_durations']:,}
          Long trips (>24h): {results['duration_checks']['long_trips']:,}

        ========================================
        """

        return report
