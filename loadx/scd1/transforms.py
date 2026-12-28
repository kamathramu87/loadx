"""Validation and preparation of SCD1 source and target data."""
from __future__ import annotations

from typing import TYPE_CHECKING, Any

import pyspark.sql.functions as f

from loadx.exceptions import (
    BusinessKeysEmptyError,
    DataValidationError,
    EmptyDataExceptionError,
)
from loadx.utils.delta import quote_identifier, validate_no_map_columns

if TYPE_CHECKING:
    from pyspark.sql import DataFrame

MAX_REPORTED_KEYS = 5


def prepare_source(df_src: DataFrame, business_keys: list[str]) -> DataFrame:
    """Validate the source and collapse exact duplicates to one row per key."""
    if not business_keys:
        raise BusinessKeysEmptyError
    missing = [c for c in business_keys if c not in df_src.columns]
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
    conflicts = _duplicate_keys(rows, business_keys)
    if conflicts:
        raise DataValidationError(
            f"Source has different rows for the same business key, e.g. {conflicts}. "
            "SCD1 keeps one row per key, so pass only the latest row for each key."
        )
    return rows


def validate_target(df_tgt: DataFrame, business_keys: list[str]) -> None:
    """Reject targets where one source row would update several target rows."""
    duplicates = _duplicate_keys(df_tgt, business_keys)
    if duplicates:
        raise DataValidationError(
            f"Target has more than one row for business key(s), e.g. {duplicates}"
        )


def _duplicate_keys(df: DataFrame, business_keys: list[str]) -> list[dict[str, Any]]:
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
