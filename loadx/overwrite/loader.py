"""Overwrite strategy: replace a whole table or one slice of it."""

from __future__ import annotations

import logging
from typing import TYPE_CHECKING

import pyspark.sql.functions as f

from loadx.exceptions import (
    ConfigurationError,
    DataValidationError,
    EmptyDataExceptionError,
)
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


class OverwriteLoader:
    """Loader that replaces the rows of a Delta table with the source rows."""

    def __init__(self, spark_session: SparkSession | None = None) -> None:
        self.spark = SparkSessionFactory.get_or_create_session(spark_session)

    def load(
        self,
        df_src: DataFrame,
        target_table: str,
        replace_where: str | None = None,
        add_new_columns: bool = False,
    ) -> DataFrame:
        """Replace all rows, or the rows matching a condition, and return the table.

        Creates the table if it is missing. The replacement is atomic: readers see
        either the old rows or the new ones. Source rows are written as they are,
        including duplicates. An empty source is rejected rather than clearing the
        table.

        Requires a Delta-enabled Spark session and an existing schema.

        Args:
            df_src: Rows to write.
            target_table: Unquoted table, schema.table, or catalog.schema.table name.
                An existing table must have the same column names as the source, in
                any order, unless `add_new_columns` is set. The table keeps its
                partitioning and properties.
            replace_where: SQL condition choosing the rows to replace, such as
                `"order_date = '2026-01-31'"` or `"region IN ('EU', 'UK')"`. Rows
                that do not match are kept. Every source row must match. The
                table does not need to be partitioned by the columns used. By
                default, the whole table is replaced. The text is run as SQL, so do
                not build it from untrusted input.
            add_new_columns: Add source columns that the table lacks, instead of
                raising an error. Rows that are kept get nulls there.
                Needs permission to alter the table. Columns are never removed and
                their types never change.

        Returns:
            The complete persisted table

        Raises:
            EmptyDataExceptionError: When the source is empty
            ConfigurationError: When the table name is invalid or `replace_where`
                is blank
            DataValidationError: When source rows do not match `replace_where`, or
                the source and target columns differ
        """
        table = quote_table(target_table)
        # A blank condition is more likely a mistake than a request to replace it all.
        if replace_where is not None and not replace_where.strip():
            raise ConfigurationError("replace_where cannot be blank")
        if df_src.isEmpty():
            raise EmptyDataExceptionError("overwrite")
        if replace_where is not None:
            _validate_rows_match(df_src, replace_where)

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
            writer = writer.mode("overwrite")
            if replace_where is None:
                # A session set to dynamic mode would keep partitions absent from the source.
                writer = writer.option("partitionOverwriteMode", "static")
            else:
                writer = writer.option("replaceWhere", replace_where)
            logger.info("Overwriting %s", table)
        else:
            writer = writer.mode("error")
            logger.info("Creating %s", table)
        writer.saveAsTable(table)
        return self.spark.table(table)


def _validate_rows_match(df_src: DataFrame, replace_where: str) -> None:
    """Rows outside the replaced slice would be duplicated by every reload."""
    matches = f.coalesce(f.expr(replace_where), f.lit(False))
    if not df_src.filter(~matches).isEmpty():
        raise DataValidationError(
            f"Source has rows that do not match replace_where ({replace_where})"
        )
