"""Shared Iceberg write utility.

Consolidates the duplicated write-to-Iceberg pattern used by the bronze,
silver, and gold layer writers.
"""

import logging

from pyspark.sql import DataFrame

from etl.utils.constants import ICEBERG_FORMAT, ICEBERG_METADATA_OPTIONS

logger = logging.getLogger(__name__)


def write_iceberg_table(
    df: DataFrame,
    table_name: str,
    mode: str = "append",
) -> None:
    """Write a DataFrame to an Iceberg table with standard options.

    Parameters
    ----------
    df:
        Spark DataFrame to persist.
    table_name:
        Target Iceberg table name.
    mode:
        Spark write mode ("append" or "overwrite").
    """
    logger.info("Writing data to %s (mode=%s)...", table_name, mode)

    writer = df.write.format(ICEBERG_FORMAT).mode(mode)
    for key, value in ICEBERG_METADATA_OPTIONS.items():
        writer = writer.option(key, value)
    writer.saveAsTable(table_name)

    logger.info("Successfully wrote to %s", table_name)
