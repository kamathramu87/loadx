"""Append strategy: add rows and leave the existing ones alone."""

from __future__ import annotations

import logging
import time
from typing import TYPE_CHECKING

from loadx.plan import INSERT, LoadPlan, with_change_type
from loadx.summary import summarize
from loadx.utils.delta import (
    add_columns,
    new_columns,
    quote_table,
    select_columns,
    validate_same_columns,
    with_empty_columns,
)
from loadx.utils.spark_factory import SparkSessionFactory
from loadx.utils.types import fit_for_write
from loadx.utils.writes import append, create_table

if TYPE_CHECKING:
    from pyspark.sql import DataFrame, SparkSession

    from loadx.summary import LoadSummary, RowCounts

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
    ) -> LoadSummary:
        """Add all source rows to a Delta table.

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
            What the load wrote, with the complete table in `table`

        Raises:
            ConfigurationError: When the table name is invalid
            DataValidationError: When the source and target columns differ, or a value
                does not fit the type of its target column
        """
        started = time.perf_counter()
        table = quote_table(target_table)
        counts = self._plan(
            df_src=df_src,
            target_table=target_table,
            add_new_columns=add_new_columns,
        ).write()
        return summarize(self.spark, table, target_table, counts, started, logger)

    def preview(
        self,
        df_src: DataFrame,
        target_table: str,
        add_new_columns: bool = False,
    ) -> DataFrame:
        """Return the rows that `load()` would write, without writing anything.

        Takes the same arguments and runs the same checks as `load()`. The column
        `_change_type` says what happens to each row, which is always
        `insert`.
        `load()` works the rows out again, so it uses the
        source as it is then.
        """
        return self._plan(
            df_src=df_src,
            target_table=target_table,
            add_new_columns=add_new_columns,
        ).preview()

    def _plan(
        self,
        df_src: DataFrame,
        target_table: str,
        add_new_columns: bool,
    ) -> LoadPlan:
        table = quote_table(target_table)
        if not self.spark.catalog.tableExists(table):

            def create() -> RowCounts:
                logger.info("Creating %s", table)
                return create_table(self.spark, df_src, table)

            return LoadPlan(lambda: with_change_type(df_src, INSERT), create)

        target = self.spark.table(table)
        added = new_columns(df_src.schema, target.columns) if add_new_columns else []
        target = with_empty_columns(target, added)
        validate_same_columns(df_src.columns, target.columns)
        rows = fit_for_write(df_src, target.schema)

        def write() -> RowCounts:
            logger.info("Appending to %s", table)
            add_columns(self.spark, target_table, added)
            return append(self.spark, rows, table)

        return LoadPlan(
            lambda: with_change_type(select_columns(rows, target.columns), INSERT),
            write,
        )
