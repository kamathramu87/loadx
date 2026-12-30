"""Change feed (CDC) strategy: apply insert, update and delete records."""

from __future__ import annotations

import logging
import time
from typing import TYPE_CHECKING

from loadx.cdc import transforms as c
from loadx.cdc.config import (
    COL_IS_DELETE,
    DEFAULT_OPERATION_COLUMN,
    CDCFeed,
)
from loadx.cdc.delta import merge_latest, preview_latest, validate_same_sequence
from loadx.plan import INSERT, LoadPlan, with_change_type
from loadx.scd1.transforms import validate_target as validate_scd1_target
from loadx.scd2 import transforms as t
from loadx.scd2.config import OPEN_END_DATE, SCD2Config, ValidityEnd, ValidityType
from loadx.scd2.delta import persist_changes, preview_changes, read_last_snapshot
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
    from datetime import datetime

    from pyspark.sql import DataFrame, SparkSession

    from loadx.cdc.config import (
        CDCOperations,
    )
    from loadx.scd2.config import SCD2ColumnNames
    from loadx.summary import LoadSummary, RowCounts

logger = logging.getLogger(__name__)


class CDCLoader:
    """Apply a source database's change feed to a Delta table.

    A change feed holds one record per insert, update or delete, as written by tools
    such as Debezium or AWS DMS, or by Delta change data feed. `load_scd1()` keeps
    the current rows only, and `load_scd2()` keeps every version.

    Insert and update records must hold the complete new row. A batch can hold many
    changes per key, in any order. Loading the same batch again changes nothing, and
    an empty batch is allowed. Loads need a Delta-enabled Spark session and an
    existing schema, and only one load may write to a table at a time.
    """

    def __init__(self, spark_session: SparkSession | None = None) -> None:
        self.spark = SparkSessionFactory.get_or_create_session(spark_session)

    def load_scd1(
        self,
        df_changes: DataFrame,
        target_table: str,
        business_keys: list[str] | str,
        sequence_columns: list[str] | str,
        operation_column: str = DEFAULT_OPERATION_COLUMN,
        operations: CDCOperations | None = None,
        non_copy_fields: list[str] | None = None,
        add_new_columns: bool = False,
    ) -> LoadSummary:
        """Apply changes to a table with one current row per key.

        The last change of each key wins: an insert or update replaces the row, and a
        delete removes it. Changes older than the stored row are skipped.

        The table keeps the sequence columns to know how recent each row is. Nothing
        is kept for a deleted key, so an insert or update that arrives in a later
        batch than the delete adds the row again, even if it is older. Load batches in
        order, or use `load_scd2()`, which remembers deletes.

        Args:
            df_changes: Change records.
            target_table: Unquoted table, schema.table, or catalog.schema.table name.
                Created if missing. An existing table must have the source columns
                except `operation_column` and `non_copy_fields`. Rows with a null
                sequence count as older than any change, so sequence columns can be
                added to a table that was loaded another way.
            business_keys: Column(s) that uniquely identify a row.
            sequence_columns: Column(s) that order the changes of a key, most
                significant first, such as a commit time and a log position. Strings
                are ordered as text, so "10" comes before "9".
            operation_column: Column that says what each record does.
            operations: Meaning of the values in `operation_column`. The default
                covers common tools; see `CDCOperations`.
            non_copy_fields: Source columns to leave out of the table.
            add_new_columns: Add source columns that the table lacks, instead of
                raising an error. Rows already in the table get nulls there until
                a change updates them.
                Needs permission to alter the table. Columns are never removed and
                their types never change.

        Returns:
            What the load wrote, with the complete table in `table`

        Raises:
            BusinessKeysEmptyError: When no business keys are provided
            ConfigurationError: When parameters are invalid
            DataValidationError: When columns are missing or differ from the table's,
                an operation is unknown, a key or sequence is null, or the order of
                two different changes to one key cannot be determined
        """
        started = time.perf_counter()
        table = quote_table(target_table)
        counts = self._plan_scd1(
            df_changes=df_changes,
            target_table=target_table,
            business_keys=business_keys,
            sequence_columns=sequence_columns,
            operation_column=operation_column,
            operations=operations,
            non_copy_fields=non_copy_fields,
            add_new_columns=add_new_columns,
        ).write()
        return summarize(self.spark, table, target_table, counts, started, logger)

    def preview_scd1(
        self,
        df_changes: DataFrame,
        target_table: str,
        business_keys: list[str] | str,
        sequence_columns: list[str] | str,
        operation_column: str = DEFAULT_OPERATION_COLUMN,
        operations: CDCOperations | None = None,
        non_copy_fields: list[str] | None = None,
        add_new_columns: bool = False,
    ) -> DataFrame:
        """Return the rows that `load_scd1()` would write, without writing anything.

        Takes the same arguments and runs the same checks as `load_scd1()`. The column
        `_change_type` says what happens to each row: `insert`,
        `update` or `delete`.
        Unchanged rows are left out. `load_scd1()` works the rows out again, so it uses the
        source as it is then.
        """
        return self._plan_scd1(
            df_changes=df_changes,
            target_table=target_table,
            business_keys=business_keys,
            sequence_columns=sequence_columns,
            operation_column=operation_column,
            operations=operations,
            non_copy_fields=non_copy_fields,
            add_new_columns=add_new_columns,
        ).preview()

    def _plan_scd1(
        self,
        df_changes: DataFrame,
        target_table: str,
        business_keys: list[str] | str,
        sequence_columns: list[str] | str,
        operation_column: str,
        operations: CDCOperations | None,
        non_copy_fields: list[str] | None,
        add_new_columns: bool,
    ) -> LoadPlan:
        table = quote_table(target_table)
        feed = CDCFeed.create(
            business_keys,
            sequence_columns,
            operation_column,
            operations,
            non_copy_fields,
        )
        c.validate_columns(df_changes, feed)
        changes = c.prepare_changes(df_changes, feed)
        if not self.spark.catalog.tableExists(table):
            latest = c.latest_changes(
                changes, feed.business_keys, feed.sequence_columns
            )
            rows = latest.filter(~t.col(COL_IS_DELETE)).drop(COL_IS_DELETE)

            def create() -> RowCounts:
                logger.info("Creating %s", table)
                return create_table(self.spark, rows, table)

            return LoadPlan(lambda: with_change_type(rows, INSERT), create)

        target = self.spark.table(table)
        stored = changes.drop(COL_IS_DELETE)
        added = new_columns(stored.schema, target.columns) if add_new_columns else []
        target = with_empty_columns(target, added)
        validate_same_columns(stored.columns, target.columns)
        validate_scd1_target(target, feed.business_keys)
        c.validate_sequence_types(changes, target, feed)
        # Other columns only matter in the changes that get written.
        identity = [*feed.business_keys, *feed.sequence_columns]
        others = [name for name in changes.columns if name not in identity]
        changes = fit_to_table(changes, target.schema, identity, skip=others)
        newest = c.latest_changes(changes, feed.business_keys, feed.sequence_columns)
        newest = fit_to_table(newest, target.schema, identity)
        validate_same_sequence(
            newest, target, feed.business_keys, feed.sequence_columns
        )

        def write() -> RowCounts:
            logger.info("Merging changes into %s", table)
            add_columns(self.spark, target_table, added)
            return merge_latest(
                self.spark,
                newest,
                target_table,
                feed.business_keys,
                feed.sequence_columns,
            )

        return LoadPlan(
            lambda: preview_latest(
                newest, target, feed.business_keys, feed.sequence_columns
            ),
            write,
        )

    def load_scd2(
        self,
        df_changes: DataFrame,
        target_table: str,
        business_keys: list[str] | str,
        sequence_columns: list[str] | str,
        operation_column: str = DEFAULT_OPERATION_COLUMN,
        operations: CDCOperations | None = None,
        ignore_columns: list[str] | None = None,
        non_copy_fields: list[str] | None = None,
        open_end_date: datetime | None = OPEN_END_DATE,
        scd_columns: SCD2ColumnNames | dict[str, str] | None = None,
        enable_latest_record_flag: bool = False,
        add_new_columns: bool = False,
        validity_type: ValidityType | str = ValidityType.TIMESTAMP,
        validity_end: ValidityEnd | str = ValidityEnd.EXCLUSIVE,
    ) -> LoadSummary:
        """Apply changes to a table that keeps every version.

        Each insert or update that changes a value starts a version, and a delete
        closes the current one with `delete_flag` set. The table has the same layout
        as one written by `SCD2Loader.load()` with full snapshots, so a table first
        loaded from a snapshot can continue from a change feed. Changes up to the
        last snapshot date are then skipped.

        Changes older than the latest version or delete of their key are skipped,
        not inserted into its history.

        Args:
            df_changes: Change records.
            target_table: Unquoted table, schema.table, or catalog.schema.table name.
                Created if missing.
            business_keys: Column(s) that uniquely identify a dimension member.
            sequence_columns: Column(s) that order the changes of a key, most
                significant first. The first must be the time of the change, as a
                date, timestamp or string parseable as one, and becomes
                `valid_from`. The others order changes with the same time and are not
                stored; only the last change of a key at one time becomes a version.
            operation_column: Column that says what each record does.
            operations: Meaning of the values in `operation_column`. The default
                covers common tools; see `CDCOperations`.
            ignore_columns: Columns whose changes do not start a new version.
            non_copy_fields: Source columns to leave out of the table.
            open_end_date: `valid_until` of current versions. Use the same value for
                every load.
            scd_columns: Other names for the SCD2 columns; see `SCD2ColumnNames`.
            enable_latest_record_flag: Add a column marking the latest version of
                each key. Set it from the first load.
            add_new_columns: Add source columns that the table lacks, instead of
                raising an error. Rows already in the table get nulls there. A
                change with a value in a new column starts a new version.
                Needs permission to alter the table. Columns are never removed and
                their types never change.
            validity_type: ``"timestamp"`` or ``"date"``, the type of `valid_from` and
                `valid_until`. With ``"date"``, the first sequence column must not
                have a time of day.
            validity_end: ``"exclusive"`` when a closed version ends where the next one
                starts. ``"inclusive"`` when it ends one second earlier, or one day
                for dates; the first sequence column must then be in whole seconds.
                Use the same value for every load.

        Returns:
            What the load wrote, with the complete table in `table`

        Raises:
            BusinessKeysEmptyError: When no business keys are provided
            ConfigurationError: When parameters are invalid
            DataValidationError: When columns are missing, reserved or differ from
                the table's, an operation is unknown, a key or sequence is null or not
                a valid time, or the order of two different changes to one key cannot
                be determined
        """
        started = time.perf_counter()
        table = quote_table(target_table)
        counts = self._plan_scd2(
            df_changes=df_changes,
            target_table=target_table,
            business_keys=business_keys,
            sequence_columns=sequence_columns,
            operation_column=operation_column,
            operations=operations,
            ignore_columns=ignore_columns,
            non_copy_fields=non_copy_fields,
            open_end_date=open_end_date,
            scd_columns=scd_columns,
            enable_latest_record_flag=enable_latest_record_flag,
            add_new_columns=add_new_columns,
            validity_type=validity_type,
            validity_end=validity_end,
        ).write()
        return summarize(self.spark, table, target_table, counts, started, logger)

    def preview_scd2(
        self,
        df_changes: DataFrame,
        target_table: str,
        business_keys: list[str] | str,
        sequence_columns: list[str] | str,
        operation_column: str = DEFAULT_OPERATION_COLUMN,
        operations: CDCOperations | None = None,
        ignore_columns: list[str] | None = None,
        non_copy_fields: list[str] | None = None,
        open_end_date: datetime | None = OPEN_END_DATE,
        scd_columns: SCD2ColumnNames | dict[str, str] | None = None,
        enable_latest_record_flag: bool = False,
        add_new_columns: bool = False,
        validity_type: ValidityType | str = ValidityType.TIMESTAMP,
        validity_end: ValidityEnd | str = ValidityEnd.EXCLUSIVE,
    ) -> DataFrame:
        """Return the rows that `load_scd2()` would write, without writing anything.

        Takes the same arguments and runs the same checks as `load_scd2()`. The column
        `_change_type` says what happens to each row: `insert` for a
        new version or `update` for an existing one, mostly to close it.
        Unchanged rows are left out. `load_scd2()` works the rows out again, so it uses the
        source as it is then.
        """
        return self._plan_scd2(
            df_changes=df_changes,
            target_table=target_table,
            business_keys=business_keys,
            sequence_columns=sequence_columns,
            operation_column=operation_column,
            operations=operations,
            ignore_columns=ignore_columns,
            non_copy_fields=non_copy_fields,
            open_end_date=open_end_date,
            scd_columns=scd_columns,
            enable_latest_record_flag=enable_latest_record_flag,
            add_new_columns=add_new_columns,
            validity_type=validity_type,
            validity_end=validity_end,
        ).preview()

    def _plan_scd2(
        self,
        df_changes: DataFrame,
        target_table: str,
        business_keys: list[str] | str,
        sequence_columns: list[str] | str,
        operation_column: str,
        operations: CDCOperations | None,
        ignore_columns: list[str] | None,
        non_copy_fields: list[str] | None,
        open_end_date: datetime | None,
        scd_columns: SCD2ColumnNames | dict[str, str] | None,
        enable_latest_record_flag: bool,
        add_new_columns: bool,
        validity_type: ValidityType | str,
        validity_end: ValidityEnd | str,
    ) -> LoadPlan:
        table = quote_table(target_table)
        feed = CDCFeed.create(
            business_keys,
            sequence_columns,
            operation_column,
            operations,
            non_copy_fields,
        )
        config = SCD2Config.create(
            business_keys=feed.business_keys,
            date_column=feed.sequence_columns[0],
            ignore_columns=ignore_columns,
            open_end_date=open_end_date,
            scd_columns=scd_columns,
            enable_latest_record_flag=enable_latest_record_flag,
            validity_type=validity_type,
            validity_end=validity_end,
        )
        t.validate_config(config)
        c.validate_columns(df_changes, feed)
        stored = df_changes.drop(
            feed.operation_column, *feed.sequence_columns[1:], *feed.non_copy_fields
        ).columns
        t.validate_column_names(stored, config)

        dated = t.normalize_snapshot_dates(df_changes, config.date_column)
        changes = c.prepare_changes(dated, feed)
        t.validate_precision(changes, config)
        rows = c.to_scd2_rows(changes, feed, config)
        source_columns = [name for name in stored if name != config.date_column]

        target = None
        added = []
        if self.spark.catalog.tableExists(table):
            target = self.spark.table(table)
            if add_new_columns:
                added = new_columns(
                    df_changes.select(*t.cols(source_columns)).schema, target.columns
                )
                target = with_empty_columns(target, added)
            t.validate_date_target(changes, target, config)
            target = t.read_validity(target, config)
            t.validate_target(target, config, source_columns)
            rows = fit_to_table(
                rows, target.schema, config.business_keys, skip=[config.date_column]
            )
            last_snapshot = read_last_snapshot(self.spark, target_table)
            rows = c.add_target_versions(
                rows, target, config, source_columns, last_snapshot
            )
        operations_to_merge = t.build_changes(rows, target, config, source_columns)

        def write() -> RowCounts:
            logger.info("Writing changes to %s", table)
            return persist_changes(
                self.spark, operations_to_merge, target_table, target, config, added
            )

        return LoadPlan(
            lambda: preview_changes(
                self.spark, operations_to_merge, target_table, target, config
            ),
            write,
        )
