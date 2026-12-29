"""Validation and preparation of change feed records."""

from __future__ import annotations

from typing import TYPE_CHECKING

import pyspark.sql.functions as f
from pyspark.sql.types import NumericType, StringType
from pyspark.sql.window import Window

from loadx.cdc.config import COL_IS_DELETE
from loadx.exceptions import DataValidationError
from loadx.scd1.transforms import duplicate_keys
from loadx.scd2 import transforms as t
from loadx.scd2.config import COL_DELETED, COL_ORIG_VALID_FROM, COL_ROW_HASH_CHANGED
from loadx.utils.delta import validate_no_map_columns

if TYPE_CHECKING:
    from pyspark.sql import DataFrame

    from loadx.cdc.config import CDCFeed, CDCOperations
    from loadx.scd2.config import SCD2Config

MAX_REPORTED_VALUES = 5
COL_RANK = "_loadx_rank"
COL_ACTIVE_FROM = "_loadx_active_from"
COL_CLOSED_AT = "_loadx_closed_at"
COL_STORED_HASH = "_loadx_stored_hash"

SAME_SEQUENCE_HINT = (
    "Load all changes that share a sequence value in one batch, and add a column to "
    "sequence_columns that orders them, such as a log position."
)


def validate_columns(df: DataFrame, feed: CDCFeed) -> None:
    required = [*feed.business_keys, *feed.sequence_columns, feed.operation_column]
    missing = [c for c in required if c not in df.columns]
    if missing:
        raise DataValidationError(f"Missing required columns: {missing}")
    unknown = [c for c in feed.non_copy_fields if c not in df.columns]
    if unknown:
        raise DataValidationError(
            f"non_copy_fields not found in source DataFrame: {unknown}"
        )
    kept = df.drop(*feed.non_copy_fields)
    reserved = {COL_IS_DELETE, COL_ACTIVE_FROM, COL_CLOSED_AT, COL_STORED_HASH}
    collisions = [c for c in kept.columns if c.lower() in reserved]
    if collisions:
        raise DataValidationError(
            f"Source columns use names reserved for processing: {collisions}. "
            "Rename them or list them in non_copy_fields."
        )
    validate_no_map_columns(kept.schema)


def validate_sequence_types(
    changes: DataFrame, target: DataFrame, feed: CDCFeed
) -> None:
    """Reject numbers for a text sequence column, where "10" sorts before "9"."""
    numeric = [
        name
        for name in feed.sequence_columns
        if isinstance(changes.schema[name].dataType, NumericType)
        and isinstance(target.schema[name].dataType, StringType)
    ]
    if numeric:
        raise DataValidationError(
            f"Sequence columns {numeric} are numbers, but the table stores them as text, "
            "which sorts differently. Change the column type in the table."
        )


def prepare_changes(df: DataFrame, feed: CDCFeed) -> DataFrame:
    """Validate the records and replace the operation column with `COL_IS_DELETE`.

    Attributes of delete records are cleared, because tools disagree on whether they
    hold the old row or nulls.
    """
    changes = _mark_deletes(df.drop(*feed.non_copy_fields), feed)
    identity = [*feed.business_keys, *feed.sequence_columns]
    has_null = f.greatest(*[c.isNull() for c in t.cols(identity)], f.lit(False))
    if not changes.filter(has_null).isEmpty():
        raise DataValidationError(
            f"Changes have a null value in business keys or sequence columns {identity}"
        )
    conflicts = duplicate_keys(changes, identity)
    if conflicts:
        raise DataValidationError(
            "Different changes have the same business key and sequence, so their order "
            f"is unknown, e.g. {conflicts}. Add a column to sequence_columns that "
            "orders them, such as a log position."
        )
    return changes


def _mark_deletes(df: DataFrame, feed: CDCFeed) -> DataFrame:
    _validate_operations(df, feed.operation_column, feed.operations)
    operation = f.lower(f.trim(t.col(feed.operation_column).cast("string")))
    is_delete = operation.isin(*feed.operations.delete)
    identity = {*feed.business_keys, *feed.sequence_columns}
    columns = [
        t.col(c) if c in identity else f.when(~is_delete, t.col(c)).alias(c)
        for c in df.columns
        if c != feed.operation_column
    ]
    return (
        df.filter(~operation.isin(*feed.operations.ignore))
        .select(*columns, is_delete.alias(COL_IS_DELETE))
        .distinct()
    )


def _validate_operations(df: DataFrame, column: str, operations: CDCOperations) -> None:
    known = [*operations.upsert, *operations.delete, *operations.ignore]
    operation = f.lower(f.trim(t.col(column).cast("string")))
    unknown = (
        df.filter(operation.isNull() | ~operation.isin(*known))
        .select(t.col(column).cast("string"))
        .distinct()
        .limit(MAX_REPORTED_VALUES)
        .collect()
    )
    if unknown:
        raise DataValidationError(
            f"Unknown values in operation column {column!r}: {[r[0] for r in unknown]}. "
            "Describe your feed's values with CDCOperations."
        )


def latest_changes(
    changes: DataFrame, group: list[str], sequence_columns: list[str]
) -> DataFrame:
    """Keep the last change of each group in sequence order."""
    window = Window.partitionBy(*t.cols(group)).orderBy(
        *[c.desc() for c in t.cols(sequence_columns)]
    )
    rank = t.temporary_column(changes.columns, COL_RANK)
    return (
        changes.withColumn(rank, f.row_number().over(window))
        .filter(f.col(rank) == 1)
        .drop(rank)
    )


def add_target_versions(
    changes: DataFrame,
    df_tgt: DataFrame,
    config: SCD2Config,
    source_columns: list[str],
    last_snapshot: int | None,
) -> DataFrame:
    """Drop changes the target already covers and add the active versions they affect.

    Unlike snapshots, changes of different keys may arrive in any order, so each one
    is compared with the history of its own key. `last_snapshot` is the date up to
    which `SCD2Loader.load()` loaded the table; such a load covers every key.
    """
    if last_snapshot is not None:
        loaded = f.timestamp_micros(f.lit(last_snapshot))
        changes = changes.filter(t.col(config.date_column) > loaded)

    names = config.scd_columns
    is_active = t.is_active(config)
    keys = config.business_keys
    history = df_tgt.groupBy(*t.cols(keys)).agg(
        f.max(f.when(is_active, t.col(names.valid_from))).alias(COL_ACTIVE_FROM),
        f.max(f.when(~is_active, t.col(names.valid_until))).alias(COL_CLOSED_AT),
    )
    dated = changes.join(history, on=keys, how="left")
    date = t.col(config.date_column)
    active = t.active_versions(df_tgt, config, f.col(COL_ORIG_VALID_FROM)).withColumn(
        COL_DELETED, f.lit(False)
    )
    _validate_same_date(
        dated.filter(date == f.col(COL_ACTIVE_FROM)), active, config, source_columns
    )

    # A version may start when the previous one closed, so that date is still open.
    newer = dated.filter(
        f.coalesce(date > f.col(COL_ACTIVE_FROM), f.lit(True))
        & f.coalesce(date >= f.col(COL_CLOSED_AT), f.lit(True))
    ).select(*t.cols(changes.columns))
    affected = active.join(newer.select(*t.cols(keys)), on=keys, how="left_semi")
    return newer.unionByName(affected.select(*t.cols(changes.columns)))


def _validate_same_date(
    changes: DataFrame,
    active: DataFrame,
    config: SCD2Config,
    source_columns: list[str],
) -> None:
    """Reject changes that contradict the version starting on the same date.

    Equal ones are repeated loads. For others, the order is unknown: the target does
    not store the remaining sequence columns.
    """
    keys = config.business_keys
    stored = t.apply_hash_columns(active, config, source_columns).select(
        *t.cols(keys), f.col(COL_ROW_HASH_CHANGED).alias(COL_STORED_HASH)
    )
    conflicts = (
        t.apply_hash_columns(changes, config, source_columns)
        .join(stored, on=keys)
        .filter(f.col(COL_ROW_HASH_CHANGED) != f.col(COL_STORED_HASH))
        .select(*t.cols([*keys, config.date_column]))
        .limit(MAX_REPORTED_VALUES)
        .collect()
    )
    if conflicts:
        raise DataValidationError(
            f"Changes differ from the stored version with the same {config.date_column}, "
            f"e.g. {[r.asDict() for r in conflicts]}. {SAME_SEQUENCE_HINT}"
        )


def to_scd2_rows(changes: DataFrame, feed: CDCFeed, config: SCD2Config) -> DataFrame:
    """One row per key and date in the SCD2 pipeline's layout."""
    group = [*feed.business_keys, config.date_column]
    rows = latest_changes(changes, group, feed.sequence_columns).drop(
        *feed.sequence_columns[1:]
    )
    return t.prepare_source_data(rows, config).withColumnRenamed(
        COL_IS_DELETE, COL_DELETED
    )
