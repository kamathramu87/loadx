"""Overwrite strategy: replace a whole table or one slice of it."""

from __future__ import annotations

import logging
import time
from typing import TYPE_CHECKING

import pyspark.sql.functions as f

from loadx.exceptions import (
    ConfigurationError,
    DataValidationError,
    EmptyDataExceptionError,
)
from loadx.plan import DELETE, INSERT, LoadPlan, with_change_type
from loadx.summary import summarize
from loadx.utils.delta import (
    add_columns,
    new_columns,
    quote_table,
    validate_same_columns,
    with_empty_columns,
)
from loadx.utils.spark_factory import SparkSessionFactory
from loadx.utils.types import fit_for_write
from loadx.utils.writes import create_table, overwrite

if TYPE_CHECKING:
    from pyspark.sql import DataFrame, SparkSession

    from loadx.summary import LoadSummary, RowCounts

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
    ) -> LoadSummary:
        """Replace all rows, or the rows matching a condition.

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
            What the load wrote, with the complete table in `table`

        Raises:
            EmptyDataExceptionError: When the source is empty
            ConfigurationError: When the table name is invalid or `replace_where`
                is blank
            DataValidationError: When source rows do not match `replace_where`, the
                source and target columns differ, or a value does not fit the type
                of its target column
        """
        started = time.perf_counter()
        table = quote_table(target_table)
        counts = self._plan(
            df_src=df_src,
            target_table=target_table,
            replace_where=replace_where,
            add_new_columns=add_new_columns,
        ).write()
        return summarize(self.spark, table, target_table, counts, started, logger)

    def preview(
        self,
        df_src: DataFrame,
        target_table: str,
        replace_where: str | None = None,
        add_new_columns: bool = False,
    ) -> DataFrame:
        """Return the rows that `load()` would write, without writing anything.

        Takes the same arguments and runs the same checks as `load()`. The column
        `_change_type` says what happens to each row: `insert` for
        source rows and `delete` for the rows they replace.
        `load()` works the rows out again, so it uses the
        source as it is then.
        """
        return self._plan(
            df_src=df_src,
            target_table=target_table,
            replace_where=replace_where,
            add_new_columns=add_new_columns,
        ).preview()

    def _plan(
        self,
        df_src: DataFrame,
        target_table: str,
        replace_where: str | None,
        add_new_columns: bool,
    ) -> LoadPlan:
        table = quote_table(target_table)
        # A blank condition is more likely a mistake than a request to replace it all.
        if replace_where is not None and not replace_where.strip():
            raise ConfigurationError("replace_where cannot be blank")
        if df_src.isEmpty():
            raise EmptyDataExceptionError("overwrite")
        if replace_where is not None:
            _validate_rows_match(df_src, replace_where)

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

        def preview() -> DataFrame:
            replaced = target if replace_where is None else target.filter(replace_where)
            return with_change_type(replaced, DELETE).unionByName(
                with_change_type(rows, INSERT)
            )

        def write() -> RowCounts:
            logger.info("Overwriting %s", table)
            add_columns(self.spark, target_table, added)
            return overwrite(self.spark, rows, table, replace_where)

        return LoadPlan(preview, write)


def _validate_rows_match(df_src: DataFrame, replace_where: str) -> None:
    """Rows outside the replaced slice would be duplicated by every reload."""
    matches = f.coalesce(f.expr(replace_where), f.lit(False))
    if not df_src.filter(~matches).isEmpty():
        raise DataValidationError(
            f"Source has rows that do not match replace_where ({replace_where})"
        )
