"""Delta persistence for the operation rows produced by the SCD2 transformer."""

from __future__ import annotations

from typing import TYPE_CHECKING
from uuid import uuid4

from loadx.exceptions import ConfigurationError, DataValidationError
from loadx.scd2.config import UPSERT_FLAG_COLUMN
from loadx.utils.delta import add_columns, quote_identifier, quote_table

if TYPE_CHECKING:
    from pyspark.sql import DataFrame, SparkSession
    from pyspark.sql.types import StructField

    from loadx.scd2.config import SCD2Config


# Table property holding the latest loaded snapshot date, in epoch microseconds.
LAST_SNAPSHOT_PROPERTY = "loadx.last_snapshot_micros"
# Table property that is "false" if versions end before the next one starts.
OVERLAP_PROPERTY = "loadx.validity_overlap"


def read_last_snapshot(
    spark: SparkSession, target_table: str, config: SCD2Config
) -> int | None:
    """Latest snapshot date recorded by load(), or None for tables without one.

    Also reject a table whose versions end in another way than `config` says.
    """
    rows = spark.sql(f"SHOW TBLPROPERTIES {quote_table(target_table)}").collect()
    properties = {r["key"]: r["value"] for r in rows}
    _validate_overlap(properties, target_table, config)
    value = properties.get(LAST_SNAPSHOT_PROPERTY)
    return None if value is None else int(value)


def _validate_overlap(
    properties: dict[str, str], target_table: str, config: SCD2Config
) -> None:
    stored = properties.get(OVERLAP_PROPERTY, "true").lower() == "true"
    if stored != config.validity_overlap:
        wanted = str(config.validity_overlap).lower()
        raise ConfigurationError(
            f"validity_overlap is {config.validity_overlap}, but {target_table} is "
            f"recorded as {stored}. Use the same value for every load. If the record is "
            "wrong because the table was not created by loadx, correct it with "
            f"ALTER TABLE {quote_table(target_table)} "
            f"SET TBLPROPERTIES ('{OVERLAP_PROPERTY}' = '{wanted}')"
        )


def record_last_snapshot(spark: SparkSession, target_table: str, micros: int) -> None:
    """Remember the snapshot date even when the load changed no rows."""
    spark.sql(
        f"ALTER TABLE {quote_table(target_table)} SET TBLPROPERTIES ('{LAST_SNAPSHOT_PROPERTY}' = '{micros}')"
    ).collect()


def persist_changes(
    spark: SparkSession,
    changes: DataFrame,
    target_table: str,
    target: DataFrame | None,
    config: SCD2Config,
    added: list[StructField],
) -> None:
    """Create the table from the first changes, or merge them into an existing one.

    `added` lists the columns of `target` that the stored table does not have yet.
    """
    if target is None:
        rows = changes.drop(UPSERT_FLAG_COLUMN)
        if config.validity_overlap:
            # Spark Connect runtimes may reject the "errorifexists" alias.
            rows.write.format("delta").mode("error").saveAsTable(
                quote_table(target_table)
            )
        else:
            # Only this writer can set a property together with the data.
            rows.writeTo(quote_table(target_table)).using("delta").tableProperty(
                OVERLAP_PROPERTY, "false"
            ).create()
        return
    optional = {UPSERT_FLAG_COLUMN, config.date_column}
    missing = set(changes.columns) - set(target.columns) - optional
    if missing:
        raise DataValidationError(
            f"Target is missing SCD2 output columns: {sorted(missing)}"
        )
    merge_changes(
        spark,
        changes,
        target_table,
        config.business_keys,
        config.scd_columns.valid_from,
        target.columns,
        added,
    )


def merge_changes(
    spark: SparkSession,
    changes: DataFrame,
    target_table: str,
    business_keys: list[str],
    valid_from: str,
    target_columns: list[str],
    added: list[StructField] | None = None,
) -> None:
    """Apply SCD2 operations atomically, retaining rows absent from the changes.

    Explicit assignments keep the source-only upsert_flag out of new targets.
    Match on the version start as well as the business key so closing a version
    cannot overwrite another version of the same dimension member.
    """
    missing = set(target_columns) - set(changes.columns)
    if missing:
        raise DataValidationError(
            f"Merge source is missing target columns: {sorted(missing)}"
        )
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
        spark.sql(
            f"MERGE INTO {quote_table(target_table)} AS t "  # noqa: S608 -- all identifiers are quoted
            f"USING {quote_identifier(view)} AS s ON {condition} "
            f"WHEN MATCHED AND s.`upsert_flag` = 'U' THEN UPDATE SET {assignments} "
            f"WHEN NOT MATCHED AND s.`upsert_flag` = 'I' "
            f"THEN INSERT ({columns}) VALUES ({values})"
        ).collect()
    finally:
        spark.catalog.dropTempView(view)
