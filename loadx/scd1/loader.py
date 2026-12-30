"""SCD1 (upsert) strategy: update rows in place and keep no history."""

from __future__ import annotations

import logging
import time
from typing import TYPE_CHECKING

from loadx.plan import INSERT, LoadPlan, with_change_type
from loadx.scd1.delta import merge_upsert, preview_upsert
from loadx.scd1.transforms import prepare_source, validate_target
from loadx.summary import summarize
from loadx.utils.delta import (
    add_columns,
    new_columns,
    quote_table,
    validate_same_columns,
    with_empty_columns,
)
from loadx.utils.spark_factory import SparkSessionFactory
from loadx.utils.types import fit_to_table
from loadx.utils.writes import create_table

if TYPE_CHECKING:
    from pyspark.sql import DataFrame, SparkSession

    from loadx.summary import LoadSummary, RowCounts

logger = logging.getLogger(__name__)


class SCD1Loader:
    """Slowly Changing Dimension Type 1 loader for Delta tables.

    Keeps one row per business key. A changed row replaces the old one, so earlier
    values are not kept. Use `SCD2Loader` when history matters.
    """

    def __init__(self, spark_session: SparkSession | None = None) -> None:
        self.spark = SparkSessionFactory.get_or_create_session(spark_session)

    def load(
        self,
        df_src: DataFrame,
        target_table: str,
        business_keys: list[str] | str,
        date_column: str | None = None,
        add_new_columns: bool = False,
    ) -> LoadSummary:
        """Upsert the source into a Delta table.

        Creates the table if it is missing. Otherwise, rows whose key exists are
        updated if any value changed, and rows with a new key are inserted, in one
        atomic merge. Target rows whose key is not in the source are kept, so the
        source can hold all rows or only the changed ones. Rows are never deleted.

        To load several snapshots in one call, set `date_column`. The newest row of
        each key wins, and a row older than the stored one is skipped, so snapshots
        can be loaded together or in any order with the same result.

        Requires a Delta-enabled Spark session and an existing schema.

        Args:
            df_src: Source rows, one per business key unless `date_column` is set. Exact
                duplicates are collapsed.
            target_table: Unquoted table, schema.table, or catalog.schema.table name.
                An existing table must have the same column names as the source, in
                any order, unless `add_new_columns` is set.
            business_keys: Column(s) that uniquely identify a row.
            date_column: Column with the snapshot date of each row: a date, timestamp
                or string that Spark can parse as one. It is stored in the table like
                any other column. Stored rows with a null date count as oldest.
            add_new_columns: Add source columns that the table lacks, instead of
                raising an error. Rows already in the table get nulls there until
                a load updates them.
                Needs permission to alter the table. Columns are never removed and
                their types never change.

        Returns:
            What the load wrote, with the complete table in `table`

        Raises:
            EmptyDataExceptionError: When the source is empty
            BusinessKeysEmptyError: When no business keys are provided
            ConfigurationError: When the table name is invalid or `date_column` is a
                business key
            DataValidationError: When a key is missing or null, the source has
                different rows for one key (with `date_column`, for its newest date),
                a date is null or invalid, the target has several rows for one key,
                the source has map columns, the source and target columns differ, or
                a value does not fit the type of its target column
        """
        started = time.perf_counter()
        table = quote_table(target_table)
        counts = self._plan(
            df_src=df_src,
            target_table=target_table,
            business_keys=business_keys,
            date_column=date_column,
            add_new_columns=add_new_columns,
        ).write()
        return summarize(self.spark, table, target_table, counts, started, logger)

    def preview(
        self,
        df_src: DataFrame,
        target_table: str,
        business_keys: list[str] | str,
        date_column: str | None = None,
        add_new_columns: bool = False,
    ) -> DataFrame:
        """Return the rows that `load()` would write, without writing anything.

        Takes the same arguments and runs the same checks as `load()`. The column
        `_change_type` says what happens to each row: `insert` or
        `update`, with the new values.
        Unchanged rows are left out. `load()` works the rows out again, so it uses the
        source as it is then.
        """
        return self._plan(
            df_src=df_src,
            target_table=target_table,
            business_keys=business_keys,
            date_column=date_column,
            add_new_columns=add_new_columns,
        ).preview()

    def _plan(
        self,
        df_src: DataFrame,
        target_table: str,
        business_keys: list[str] | str,
        date_column: str | None,
        add_new_columns: bool,
    ) -> LoadPlan:
        table = quote_table(target_table)
        keys = [business_keys] if isinstance(business_keys, str) else business_keys
        source = prepare_source(df_src, keys, date_column)

        if not self.spark.catalog.tableExists(table):

            def create() -> RowCounts:
                logger.info("Creating %s", table)
                return create_table(self.spark, source, table)

            return LoadPlan(lambda: with_change_type(source, INSERT), create)

        target = self.spark.table(table)
        added = new_columns(source.schema, target.columns) if add_new_columns else []
        target = with_empty_columns(target, added)
        validate_same_columns(source.columns, target.columns)
        validate_target(target, keys)
        fitted = fit_to_table(source, target.schema, keys)

        def write() -> RowCounts:
            logger.info("Merging into %s", table)
            add_columns(self.spark, target_table, added)
            return merge_upsert(self.spark, fitted, target_table, keys, date_column)

        return LoadPlan(
            lambda: preview_upsert(fitted, target, keys, date_column), write
        )
