from __future__ import annotations

import logging
import time
from typing import TYPE_CHECKING

import pyspark.sql.functions as f

from loadx.exceptions import ConfigurationError
from loadx.plan import LoadPlan, replacement_preview
from loadx.scd2 import transforms as t
from loadx.scd2.config import (
    COL_DELETED,
    DEFAULT_DATE_COLUMN,
    OPEN_END_DATE,
    SCD2Config,
    SourceType,
    ValidityEnd,
    ValidityType,
)
from loadx.scd2.delta import (
    persist_changes,
    preview_changes,
    read_last_snapshot,
    record_last_snapshot,
    replace_history,
    replacement_rows,
)
from loadx.summary import summarize
from loadx.utils.delta import (
    new_columns,
    quote_table,
    with_empty_columns,
)
from loadx.utils.spark_factory import SparkSessionFactory
from loadx.utils.types import fit_to_table

if TYPE_CHECKING:
    from datetime import datetime

    from pyspark.sql import DataFrame, SparkSession
    from pyspark.sql.types import StructField

    from loadx.scd2.config import SCD2ColumnNames
    from loadx.summary import LoadSummary, RowCounts

logger = logging.getLogger(__name__)


class SCD2Loader:
    """Slowly Changing Dimension Type 2 loader for PySpark DataFrames.

    Tracks historical changes using valid_from/valid_until date ranges,
    hash-based change detection, and active/delete flags.
    """

    def __init__(self, spark_session: SparkSession | None = None) -> None:
        self.spark = SparkSessionFactory.get_or_create_session(spark_session)

    def transform(
        self,
        df_src: DataFrame,
        business_keys: list[str] | str,
        date_column: str = DEFAULT_DATE_COLUMN,
        df_tgt: DataFrame | None = None,
        ignore_columns: list[str] | None = None,
        non_copy_fields: list[str] | None = None,
        open_end_date: datetime | None = OPEN_END_DATE,
        scd_columns: SCD2ColumnNames | dict[str, str] | None = None,
        enable_latest_record_flag: bool = False,
        source_type: SourceType = SourceType.FULL,
        max_delete_fraction: float | None = None,
        validity_type: ValidityType | str = ValidityType.TIMESTAMP,
        validity_end: ValidityEnd | str = ValidityEnd.EXCLUSIVE,
    ) -> DataFrame:
        """Return the SCD2 history of a snapshot without writing a table.

        With `df_tgt`, return only the rows to insert or update in that table.
        Use `load()` to write the result to a Delta table.

        Args:
            df_src: Source DataFrame containing the data to process
            business_keys: List of columns that constitute the business key
            date_column: Snapshot column of Spark type date, timestamp,
                timestamp_ntz, or string parseable by Spark's timestamp cast.
                Normalized to timestamp before validation and processing.
                Dates and values without an offset use the Spark session time
                zone. Invalid strings and unsupported types raise DataValidationError.
            df_tgt: Existing SCD2 table for an incremental load, typically the
                full dimension table built from earlier outputs. It must contain
                the source columns plus `valid_from` and `valid_until`. Only
                current records (`valid_until == open_end_date`) are processed;
                closed history keeps its dates and attributes. With
                `enable_latest_record_flag=True`, pass the full history with all
                configured SCD2 columns: a reappearing key also emits an update
                clearing its previous closed version's latest flag.
                Each business key may have at most one current record. Source
                rows dated before the latest target `valid_from` are ignored, and
                rows on that date must match the target. A source older than the latest `valid_from` or closed
                `valid_until` raises `OldDataExceptionError`. A load that changed
                nothing leaves no date in the target, so a late snapshot after it
                is only detected by `load()`. The result holds only merge
                operations: apply it by matching on the business keys plus
                `valid_from`, updating `U` rows and inserting `I` rows.
            ignore_columns: Columns to ignore when calculating row hashes
            non_copy_fields: Fields to exclude from source to target
            open_end_date: Date to use for active records (default: 9999-12-31).
                Naive values use the Spark session time zone; time-zone-aware
                values are exact instants. Must match the value the target was
                written with.
            scd_columns: Override default SCD2 output column names. Accepts an
                `SCD2ColumnNames` instance (recommended, full IDE type hints) or a plain
                dict with any subset of keys: `valid_from`, `valid_until`,
                `active_flag`, `delete_flag`, `row_hash`, `insert_date`,
                `latest_record_flag`. Other keys raise ConfigurationError.
            enable_latest_record_flag: When `True`, adds a `latest_record_flag` column
                that is `True` for the most recent record per business key.
            source_type: ``"full"`` (default) for full snapshot sources where
                deletions are detected between snapshots and a ``delete_flag``
                column is included in the output. ``"incremental"`` for feeds
                that only contain changed/new records — deletion detection is
                skipped and ``delete_flag`` is omitted from the output.
            max_delete_fraction: Largest share of keys, from 0 to 1, that may
                disappear between one snapshot and the next. A load that would close
                more raises `DataValidationError` and writes nothing, which protects
                the table from an incomplete snapshot. Checking reads the source once
                more. Only for ``"full"`` sources. By default, there is no limit.
            validity_type: ``"timestamp"`` (default) or ``"date"``, the type of
                `valid_from` and `valid_until`. With ``"date"``, snapshot dates must
                not have a time of day.
            validity_end: ``"exclusive"`` (default) when a closed version's
                `valid_until` equals the next version's `valid_from`. With
                ``"inclusive"``, it is one day earlier for dates and one second
                earlier for timestamps, which must then be whole seconds. Use the same value, and the same
                `validity_type`, for every load of a table.

        Returns:
            DataFrame with SCD2 columns and transformations applied

        Raises:
            EmptyDataExceptionError: When source DataFrame is empty
            OldDataExceptionError: When source data is older than target data
            BusinessKeysEmptyError: When no business keys are provided
            ConfigurationError: When parameters are invalid, e.g. an unknown
                `source_type` or `scd_columns` key, or output column names that
                collide
            DataValidationError: When the source or target data is invalid, e.g.
                missing, reserved or map columns, null business keys or dates, rows
                that conflict on business key and snapshot date, or a target with
                more than one active record per business key

        Configuration and data validation exceptions are subclasses of
        `ValueError`; empty-source and stale-source exceptions are SCD2 errors.
        """
        config = SCD2Config.create(
            business_keys=business_keys,
            date_column=date_column,
            ignore_columns=ignore_columns,
            non_copy_fields=non_copy_fields,
            open_end_date=open_end_date,
            scd_columns=scd_columns,
            enable_latest_record_flag=enable_latest_record_flag,
            source_type=source_type,
            max_delete_fraction=max_delete_fraction,
            validity_type=validity_type,
            validity_end=validity_end,
        )
        changes, _ = self._process(df_src, df_tgt, config)
        return changes

    def load(
        self,
        df_src: DataFrame,
        target_table: str,
        business_keys: list[str] | str,
        date_column: str = DEFAULT_DATE_COLUMN,
        ignore_columns: list[str] | None = None,
        non_copy_fields: list[str] | None = None,
        open_end_date: datetime | None = OPEN_END_DATE,
        scd_columns: SCD2ColumnNames | dict[str, str] | None = None,
        enable_latest_record_flag: bool = False,
        source_type: SourceType = SourceType.FULL,
        add_new_columns: bool = False,
        max_delete_fraction: float | None = None,
        validity_type: ValidityType | str = ValidityType.TIMESTAMP,
        validity_end: ValidityEnd | str = ValidityEnd.EXCLUSIVE,
        full_history: bool = False,
    ) -> LoadSummary:
        """Transform a snapshot/feed and persist its history to a Delta table.

        Creates a missing table using Delta and error-if-exists mode. For an
        existing table, updates U operations and inserts I operations using
        business keys plus valid_from. No history or unchanged rows are deleted,
        unless full_history is set.
        Returns what the load wrote as a LoadSummary, with the complete table in its
        table attribute.

        target_table is an unquoted table, schema.table, or catalog.schema.table
        name; the schema must already exist. New tables omit upsert_flag. Existing
        tables must contain the configured SCD2 metadata and compatible business
        columns. A snapshot_date column is optional in existing targets. Other
        options match transform().

        With add_new_columns, source columns that the table lacks are added to it
        instead of raising an error. Versions already in the table get nulls there,
        so each key with a value in a new column gets a new version, unless the
        column is in ignore_columns. Columns are never removed and their types
        never change.

        max_delete_fraction protects against incomplete snapshots: if a larger share
        of keys disappears between two snapshots, the load raises DataValidationError
        and writes nothing.

        With full_history, the source holds every snapshot, and the table is built from
        it again in one atomic write. This also adds history from before the table's
        first snapshot, and corrects rows of any date. An existing table keeps its
        columns, types and properties, but every row is replaced, so insert_date becomes
        the time of this load. To protect the table, a source that starts after the
        table's first version raises DataValidationError, and one that ends before its
        last load raises OldDataExceptionError. Keys that the source lacks altogether
        are removed, unless they are more than max_delete_fraction allows.

        Source values are converted to the types of the table's columns. A value that
        does not fit, such as 10.7 in an integer column, raises DataValidationError.
        So does sending different rows for the date of the newest version, unless
        full_history is set.

        Requires a Delta-enabled Spark session (such as Databricks). Serialize
        writers to each dimension: transformation reads precede the atomic merge.
        The latest snapshot date is recorded in the table property
        loadx.last_snapshot_micros, so a batch older than the last load raises
        OldDataExceptionError even if that load changed nothing. Setting it needs
        permission to alter the table (MODIFY in Unity Catalog).
        """
        started = time.perf_counter()
        table = quote_table(target_table)
        counts = self._plan(
            df_src=df_src,
            target_table=target_table,
            business_keys=business_keys,
            date_column=date_column,
            ignore_columns=ignore_columns,
            non_copy_fields=non_copy_fields,
            open_end_date=open_end_date,
            scd_columns=scd_columns,
            enable_latest_record_flag=enable_latest_record_flag,
            source_type=source_type,
            add_new_columns=add_new_columns,
            max_delete_fraction=max_delete_fraction,
            validity_type=validity_type,
            validity_end=validity_end,
            full_history=full_history,
        ).write()
        return summarize(self.spark, table, target_table, counts, started, logger)

    def preview(
        self,
        df_src: DataFrame,
        target_table: str,
        business_keys: list[str] | str,
        date_column: str = DEFAULT_DATE_COLUMN,
        ignore_columns: list[str] | None = None,
        non_copy_fields: list[str] | None = None,
        open_end_date: datetime | None = OPEN_END_DATE,
        scd_columns: SCD2ColumnNames | dict[str, str] | None = None,
        enable_latest_record_flag: bool = False,
        source_type: SourceType = SourceType.FULL,
        add_new_columns: bool = False,
        max_delete_fraction: float | None = None,
        validity_type: ValidityType | str = ValidityType.TIMESTAMP,
        validity_end: ValidityEnd | str = ValidityEnd.EXCLUSIVE,
        full_history: bool = False,
    ) -> DataFrame:
        """Return the rows that `load()` would write, without writing anything.

        Takes the same arguments and runs the same checks as `load()`. The column
        `_change_type` says what happens to each row: `insert` for a
        new version or `update` for an existing one, mostly to close it.
        Unchanged rows are left out. With `full_history`, an existing table's rows are
        all shown as `delete` and the new ones as `insert`. `load()` works the rows out again, so it uses the
        source as it is then.
        """
        return self._plan(
            df_src=df_src,
            target_table=target_table,
            business_keys=business_keys,
            date_column=date_column,
            ignore_columns=ignore_columns,
            non_copy_fields=non_copy_fields,
            open_end_date=open_end_date,
            scd_columns=scd_columns,
            enable_latest_record_flag=enable_latest_record_flag,
            source_type=source_type,
            add_new_columns=add_new_columns,
            max_delete_fraction=max_delete_fraction,
            validity_type=validity_type,
            validity_end=validity_end,
            full_history=full_history,
        ).preview()

    def _plan(
        self,
        df_src: DataFrame,
        target_table: str,
        business_keys: list[str] | str,
        date_column: str,
        ignore_columns: list[str] | None,
        non_copy_fields: list[str] | None,
        open_end_date: datetime | None,
        scd_columns: SCD2ColumnNames | dict[str, str] | None,
        enable_latest_record_flag: bool,
        source_type: SourceType,
        add_new_columns: bool,
        max_delete_fraction: float | None,
        validity_type: ValidityType | str,
        validity_end: ValidityEnd | str,
        full_history: bool,
    ) -> LoadPlan:
        # A job parameter is text, and the text "false" would count as true.
        if not isinstance(full_history, bool):
            raise ConfigurationError(
                f"full_history must be True or False, got {full_history!r}"
            )
        table = quote_table(target_table)
        config = SCD2Config.create(
            business_keys=business_keys,
            date_column=date_column,
            ignore_columns=ignore_columns,
            non_copy_fields=non_copy_fields,
            open_end_date=open_end_date,
            scd_columns=scd_columns,
            enable_latest_record_flag=enable_latest_record_flag,
            source_type=source_type,
            max_delete_fraction=max_delete_fraction,
            validity_type=validity_type,
            validity_end=validity_end,
        )
        target = (
            self.spark.table(table) if self.spark.catalog.tableExists(table) else None
        )
        added = []
        if target is not None and add_new_columns:
            stored = df_src.drop(*(config.non_copy_fields or []), date_column)
            added = new_columns(stored.schema, target.columns)
            target = with_empty_columns(target, added)
        last_snapshot = (
            read_last_snapshot(self.spark, target_table) if target is not None else None
        )
        if target is not None and full_history:
            return self._plan_rebuild(
                df_src, target_table, target, config, added, last_snapshot
            )
        changes, source = self._process(df_src, target, config, last_snapshot)

        def write() -> RowCounts:
            counts = persist_changes(
                self.spark, changes, target_table, target, config, added
            )
            # Recorded after the data: if this fails, repeating the load is harmless.
            if source.last_snapshot != last_snapshot:
                record_last_snapshot(self.spark, target_table, source.last_snapshot)
            return counts

        return LoadPlan(
            lambda: preview_changes(self.spark, changes, target_table, target, config),
            write,
        )

    def _plan_rebuild(
        self,
        df_src: DataFrame,
        target_table: str,
        target: DataFrame,
        config: SCD2Config,
        added: list[StructField],
        last_snapshot: int | None,
    ) -> LoadPlan:
        """Plan to replace every version of an existing table."""
        # Without rows, the target only sets the column types. Hashes must be made from
        # those, or the next load would find changes in every row.
        changes, source = self._process(df_src, target.limit(0), config)
        if not target.isEmpty():
            history = t.read_validity(target, config)
            source_columns = self._source_columns(df_src, config)
            t.validate_target(history, config, source_columns, allow_duplicates=True)
            t.validate_replacement(df_src, source, history, config, last_snapshot)
        rows = replacement_rows(self.spark, changes, target_table, target, config)

        def write() -> RowCounts:
            counts = replace_history(self.spark, rows, target_table, added)
            if source.last_snapshot != last_snapshot:
                record_last_snapshot(self.spark, target_table, source.last_snapshot)
            return counts

        return LoadPlan(lambda: replacement_preview(target, rows), write)

    def _process(
        self,
        df_src: DataFrame,
        df_tgt: DataFrame | None,
        config: SCD2Config,
        last_loaded_snapshot: int | None = None,
    ) -> tuple[DataFrame, t.SourceSummary]:
        """Return the merge operations and what is known about the source."""
        t.validate_config(config)
        t.validate_required_columns(
            df_src.columns, config.business_keys, config.date_column
        )
        t.validate_source_columns(df_src, config)
        source = t.validate_source_rows(df_src, config)
        df_src = df_src.withColumn(
            config.date_column, t.fixed_snapshot_date(df_src.schema, config, source)
        )

        source_columns = self._source_columns(df_src, config)

        df = t.prepare_source_data(df_src, config)

        if df_tgt is not None:
            t.validate_date_target(df_src, df_tgt, config)
            df_tgt = t.read_validity(df_tgt, config)
        has_target = df_tgt is not None and not df_tgt.isEmpty()
        if has_target and df_tgt is not None:
            t.validate_target(df_tgt, config, source_columns)
        if df_tgt is not None:
            df = fit_to_table(
                df, df_tgt.schema, config.business_keys, skip=[config.date_column]
            )
        if has_target and df_tgt is not None:
            df, source = t.handle_incremental_load(
                df, df_tgt, config, source_columns, source, last_loaded_snapshot
            )

        if source.has_duplicates:
            df = df.distinct()
        df = (
            t.process_deletions(df, config, source)
            if config.source_type == "full"
            else df.withColumn(COL_DELETED, f.lit(False))
        )
        if config.max_delete_fraction is not None:
            t.validate_deletions(df, config)
        changes = t.build_changes(
            df, df_tgt if has_target else None, config, source_columns
        )
        return changes, source

    @staticmethod
    def _source_columns(df_src: DataFrame, config: SCD2Config) -> list[str]:
        df = df_src.drop(*config.non_copy_fields) if config.non_copy_fields else df_src
        cols = df.columns.copy()
        if config.date_column in cols:
            cols.remove(config.date_column)
        return cols
