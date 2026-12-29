"""Append strategy: add rows and leave the existing ones alone."""

from __future__ import annotations

import logging
from typing import TYPE_CHECKING

from loadx.utils.delta import (
    add_columns,
    new_columns,
    quote_table,
    validate_same_columns,
    with_empty_columns,
)
from loadx.utils.spark_factory import SparkSessionFactory

if TYPE_CHECKING:
    from pyspark.sql import DataFrame, SparkSession

logger = logging.getLogger(__name__)


class AppendLoader:
    """Loader that adds the source rows to a Delta table.

    Suits rows that never change once written, such as events or log records.
    """

    def __init__(self, spark_session: SparkSession | None = None) -> None:
        self.spark = SparkSessionFactory.get_or_create_session(spark_session)

    def load(
        self,
        df_src: DataFrame,
        target_table: str,
        add_new_columns: bool = False,
    ) -> DataFrame:
        """Add all source rows to a Delta table and return the full table.

        Creates the table if it is missing. Existing rows are never read, changed or
        removed, and source rows are written as they are, including duplicates.
        Loading the same rows twice therefore stores them twice. For loads that may
        be repeated, use `SCD1Loader` with a key, or `OverwriteLoader` with
        `replace_where`.

        An empty source is allowed and adds no rows.

        Requires a Delta-enabled Spark session and an existing schema.

        Args:
            df_src: Rows to add.
            target_table: Unquoted table, schema.table, or catalog.schema.table name.
                An existing table must have the same column names as the source, in
                any order, unless `add_new_columns` is set.
            add_new_columns: Add source columns that the table lacks, instead of
                raising an error. Rows already in the table get nulls there.
                Needs permission to alter the table. Columns are never removed and
                their types never change.

        Returns:
            The complete persisted table

        Raises:
            ConfigurationError: When the table name is invalid
            DataValidationError: When the source and target columns differ
        """
        table = quote_table(target_table)
        writer = df_src.write.format("delta")
        if self.spark.catalog.tableExists(table):
            target = self.spark.table(table)
            added = (
                new_columns(df_src.schema, target.columns) if add_new_columns else []
            )
            validate_same_columns(
                df_src.columns, with_empty_columns(target, added).columns
            )
            add_columns(self.spark, target_table, added)
            logger.info("Appending to %s", table)
            writer = writer.mode("append")
        else:
            logger.info("Creating %s", table)
            writer = writer.mode("error")
        writer.saveAsTable(table)
        return self.spark.table(table)
