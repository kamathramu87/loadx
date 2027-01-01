"""Delta persistence for the operation rows produced by the SCD2 transformer."""

from __future__ import annotations

from typing import TYPE_CHECKING
from uuid import uuid4

import pyspark.sql.functions as f
from pyspark.sql.types import DateType, TimestampNTZType, TimestampType

from loadx.exceptions import ConfigurationError, DataValidationError
from loadx.plan import INSERT, UPDATE, with_change_type
from loadx.scd2.config import UPSERT_FLAG_COLUMN
from loadx.utils.delta import add_columns, quote_identifier, quote_table
from loadx.utils.types import fit_for_write
from loadx.utils.writes import create_table, merge, overwrite

if TYPE_CHECKING:
    from pyspark.sql import Column, DataFrame, SparkSession
    from pyspark.sql.types import DataType, StructField

    from loadx.scd2.config import SCD2Config
    from loadx.summary import RowCounts


# Table property holding the latest loaded snapshot date, in epoch microseconds.
LAST_SNAPSHOT_PROPERTY = "loadx.last_snapshot_micros"


def read_last_snapshot(spark: SparkSession, target_table: str) -> int | None:
    """Latest snapshot date recorded by load(), or None for tables without one."""
    rows = spark.sql(f"SHOW TBLPROPERTIES {quote_table(target_table)}").collect()
    values = [r["value"] for r in rows if r["key"] == LAST_SNAPSHOT_PROPERTY]
    return int(values[0]) if values else None


def record_last_snapshot(spark: SparkSession, target_table: str, micros: int) -> None:
    """Remember the snapshot date even when the load changed no rows."""
    spark.sql(
        f"ALTER TABLE {quote_table(target_table)} "
        f"SET TBLPROPERTIES ('{LAST_SNAPSHOT_PROPERTY}' = '{micros}')"
    ).collect()


def persist_changes(
    spark: SparkSession,
    changes: DataFrame,
    target_table: str,
    target: DataFrame | None,
    config: SCD2Config,
    added: list[StructField],
) -> RowCounts:
    """Create the table from the first changes, or merge them into an existing one.

    `added` lists the columns of `target` that the stored table does not have yet.
    """
    if target is None:
        return create_table(
            spark, changes.drop(UPSERT_FLAG_COLUMN), quote_table(target_table)
        )
    _validate_target_columns(changes, target, config)
    return merge_changes(
        spark,
        changes,
        target_table,
        config.business_keys,
        config.scd_columns.valid_from,
        target.columns,
        added,
    )


def preview_changes(
    spark: SparkSession,
    changes: DataFrame,
    target_table: str,
    target: DataFrame | None,
    config: SCD2Config,
) -> DataFrame:
    """The versions that `persist_changes` would write."""
    if target is None:
        columns = {
            c: f.col(quote_identifier(c))
            for c in changes.columns
            if c != UPSERT_FLAG_COLUMN
        }
    else:
        columns = _stored_values(spark, changes, target_table, target, config)
    is_new = f.col(UPSERT_FLAG_COLUMN) == "I"
    return with_change_type(changes, f.when(is_new, INSERT).otherwise(UPDATE), columns)


def replacement_rows(
    spark: SparkSession,
    changes: DataFrame,
    target_table: str,
    target: DataFrame,
    config: SCD2Config,
) -> DataFrame:
    """A complete history with the columns and types of the table it replaces."""
    columns = _stored_values(spark, changes, target_table, target, config)
    rows = changes.select(*[value.alias(name) for name, value in columns.items()])
    return fit_for_write(rows, target.schema)


def replace_history(
    spark: SparkSession,
    rows: DataFrame,
    target_table: str,
    added: list[StructField],
) -> RowCounts:
    """Replace every version in the table with `rows`, in one atomic write."""
    _validate_same_schema(spark, rows.sparkSession)
    add_columns(spark, target_table, added)
    return overwrite(spark, rows, quote_table(target_table), None)


def _validate_same_schema(spark: SparkSession, source: SparkSession) -> None:
    """A DataFrame is written by its own session, which may resolve names elsewhere."""
    if source is spark:
        return
    current = "SELECT current_catalog(), current_database()"
    if spark.sql(current).first() != source.sql(current).first():
        raise ConfigurationError(
            "The source DataFrame belongs to another Spark session, which uses another "
            "schema. Create the loader with the session of the DataFrame"
        )


def _stored_values(
    spark: SparkSession,
    changes: DataFrame,
    target_table: str,
    target: DataFrame,
    config: SCD2Config,
) -> dict[str, Column]:
    """The table's columns with their values as the table stores them."""
    _validate_target_columns(changes, target, config)
    _validate_changes_columns(changes, target.columns)
    # The MERGE converts to these, such as timestamps to a stored date.
    fields = spark.table(quote_table(target_table)).schema.fields
    stored: dict[str, DataType] = {field.name: field.dataType for field in fields}
    types = {field.name: field.dataType for field in changes.schema.fields}

    def value(name: str) -> Column:
        column = f.col(quote_identifier(name))
        wanted = stored.get(name, types[name])
        is_time = isinstance(wanted, DateType | TimestampType | TimestampNTZType)
        return column.cast(wanted) if is_time and wanted != types[name] else column

    return {name: value(name) for name in target.columns}


def _validate_target_columns(
    changes: DataFrame, target: DataFrame, config: SCD2Config
) -> None:
    optional = {UPSERT_FLAG_COLUMN, config.date_column}
    missing = set(changes.columns) - set(target.columns) - optional
    if missing:
        raise DataValidationError(
            f"Target is missing SCD2 output columns: {sorted(missing)}"
        )


def _validate_changes_columns(changes: DataFrame, target_columns: list[str]) -> None:
    missing = set(target_columns) - set(changes.columns)
    if missing:
        raise DataValidationError(
            f"Merge source is missing target columns: {sorted(missing)}"
        )


def merge_changes(
    spark: SparkSession,
    changes: DataFrame,
    target_table: str,
    business_keys: list[str],
    valid_from: str,
    target_columns: list[str],
    added: list[StructField] | None = None,
) -> RowCounts:
    """Apply SCD2 operations atomically, retaining rows absent from the changes.

    Explicit assignments keep the source-only upsert_flag out of new targets.
    Match on the version start as well as the business key so closing a version
    cannot overwrite another version of the same dimension member.
    """
    _validate_changes_columns(changes, target_columns)
    # Only after every check, so that a rejected load leaves the table as it was.
    add_columns(spark, target_table, added or [])
    view = f"loadx_scd2_{uuid4().hex}"
    condition = " AND ".join(
        f"t.{quote_identifier(c)} = s.{quote_identifier(c)}"
        for c in [*business_keys, valid_from]
    )
    assignments = ", ".join(
        f"t.{quote_identifier(c)} = s.{quote_identifier(c)}" for c in target_columns
    )
    columns = ", ".join(quote_identifier(c) for c in target_columns)
    values = ", ".join(f"s.{quote_identifier(c)}" for c in target_columns)
    changes.createOrReplaceTempView(view)
    try:
        return merge(
            spark,
            f"MERGE INTO {quote_table(target_table)} AS t "  # noqa: S608 -- all identifiers are quoted
            f"USING {quote_identifier(view)} AS s ON {condition} "
            f"WHEN MATCHED AND s.`upsert_flag` = 'U' THEN UPDATE SET {assignments} "
            f"WHEN NOT MATCHED AND s.`upsert_flag` = 'I' "
            f"THEN INSERT ({columns}) VALUES ({values})",
        )
    finally:
        spark.catalog.dropTempView(view)
