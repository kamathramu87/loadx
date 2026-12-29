"""Validation and preparation of SCD1 source and target data."""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

import pyspark.sql.functions as f
from pyspark.sql.window import Window

from loadx.exceptions import (
    BusinessKeysEmptyError,
    ConfigurationError,
    DataValidationError,
    EmptyDataExceptionError,
)
from loadx.scd2.transforms import cols, snapshot_timestamp, temporary_column
from loadx.utils.delta import quote_identifier, validate_no_map_columns

if TYPE_CHECKING:
    from pyspark.sql import DataFrame

MAX_REPORTED_KEYS = 5
COL_RANK = "_loadx_rank"


def prepare_source(
    df_src: DataFrame, business_keys: list[str], date_column: str | None = None
) -> DataFrame:
    """Validate the source and reduce it to one row per key.

    Exact duplicates are collapsed. With `date_column`, only the newest row of each
    key is kept.
    """
    if not business_keys:
        raise BusinessKeysEmptyError
    if date_column in business_keys:
        raise ConfigurationError(
            f"date_column {date_column!r} cannot also be a business key"
        )
    required = [*business_keys, *([] if date_column is None else [date_column])]
    missing = [c for c in required if c not in df_src.columns]
    if missing:
        raise DataValidationError(f"Missing required columns: {missing}")
    validate_no_map_columns(df_src.schema)
    if df_src.isEmpty():
        raise EmptyDataExceptionError("scd1")

    rows = df_src.distinct()
    has_null_key = " OR ".join(f"{quote_identifier(c)} IS NULL" for c in business_keys)
    if not rows.filter(has_null_key).isEmpty():
        raise DataValidationError(
            f"Source has rows with a null value in business keys {business_keys}"
        )
    if date_column is not None:
        rows = _newest_rows(rows, business_keys, date_column)
    conflicts = duplicate_keys(rows, business_keys)
    if conflicts and date_column is not None:
        raise DataValidationError(
            f"Source has different rows for the same business key and newest "
            f"{date_column}, e.g. {conflicts}, so the latest one is unknown."
        )
    if conflicts:
        raise DataValidationError(
            f"Source has different rows for the same business key, e.g. {conflicts}. "
            "SCD1 keeps one row per key. If the source holds several snapshots, set "
            "date_column to keep the newest row for each key."
        )
    return rows


def _newest_rows(
    df: DataFrame, business_keys: list[str], date_column: str
) -> DataFrame:
    """Keep the rows with the newest date of each key, including ties."""
    snapshot_date = snapshot_timestamp(df, date_column)
    if not df.filter(snapshot_date.isNull()).isEmpty():
        raise DataValidationError(
            f"Source has rows with a null value in date_column {date_column!r}"
        )
    window = Window.partitionBy(*cols(business_keys)).orderBy(snapshot_date.desc())
    rank = temporary_column(df.columns, COL_RANK)
    return (
        df.withColumn(rank, f.rank().over(window)).filter(f.col(rank) == 1).drop(rank)
    )


def validate_target(df_tgt: DataFrame, business_keys: list[str]) -> None:
    """Reject targets where one source row would update several target rows."""
    duplicates = duplicate_keys(df_tgt, business_keys)
    if duplicates:
        raise DataValidationError(
            f"Target has more than one row for business key(s), e.g. {duplicates}"
        )


def duplicate_keys(df: DataFrame, business_keys: list[str]) -> list[dict[str, Any]]:
    # The keys are renamed so that no key can clash with the count column.
    keys = [
        f.col(quote_identifier(c)).alias(f"key_{i}")
        for i, c in enumerate(business_keys)
    ]
    rows = (
        df.select(*keys)
        .groupBy(*[f"key_{i}" for i in range(len(keys))])
        .agg(f.count(f.lit(1)).alias("row_count"))
        .filter("row_count > 1")
        .drop("row_count")
        .limit(MAX_REPORTED_KEYS)
        .collect()
    )
    return [dict(zip(business_keys, row, strict=True)) for row in rows]
