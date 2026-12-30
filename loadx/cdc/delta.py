"""Delta persistence for changes applied without history."""

from __future__ import annotations

from typing import TYPE_CHECKING
from uuid import uuid4

import pyspark.sql.functions as f

from loadx.cdc.config import COL_IS_DELETE
from loadx.cdc.transforms import MAX_REPORTED_VALUES, SAME_SEQUENCE_HINT
from loadx.exceptions import DataValidationError
from loadx.plan import DELETE, INSERT, UPDATE, with_change_type
from loadx.utils.delta import quote_identifier, quote_table
from loadx.utils.writes import merge

if TYPE_CHECKING:
    from pyspark.sql import DataFrame, SparkSession

    from loadx.summary import RowCounts


def merge_latest(
    spark: SparkSession,
    latest: DataFrame,
    target_table: str,
    business_keys: list[str],
    sequence_columns: list[str],
) -> RowCounts:
    """Update, insert and delete in one atomic MERGE, skipping older changes.

    `latest` holds one change per key.
    """
    columns = [quote_identifier(c) for c in latest.columns if c != COL_IS_DELETE]
    keys = [quote_identifier(c) for c in business_keys]
    sequence = [quote_identifier(c) for c in sequence_columns]
    attributes = [c for c in columns if c not in keys]

    table = quote_table(target_table)
    on_keys = " AND ".join(f"t.{c} = s.{c}" for c in keys)
    is_delete = f"s.{quote_identifier(COL_IS_DELETE)}"
    is_newer = newer_condition(sequence)
    assignments = ", ".join(f"t.{c} = s.{c}" for c in attributes)
    names = ", ".join(columns)
    values = ", ".join(f"s.{c}" for c in columns)

    view = f"loadx_cdc_{uuid4().hex}"
    latest.createOrReplaceTempView(view)
    try:
        return merge(
            spark,
            f"MERGE INTO {table} AS t "  # noqa: S608 -- all identifiers are quoted
            f"USING {quote_identifier(view)} AS s ON {on_keys} "
            f"WHEN MATCHED AND {is_newer} AND {is_delete} THEN DELETE "
            f"WHEN MATCHED AND {is_newer} THEN UPDATE SET {assignments} "
            f"WHEN NOT MATCHED AND NOT {is_delete} "
            f"THEN INSERT ({names}) VALUES ({values})",
        )
    finally:
        spark.catalog.dropTempView(view)


def validate_same_sequence(
    latest: DataFrame,
    target: DataFrame,
    business_keys: list[str],
    sequence_columns: list[str],
) -> None:
    """Reject changes that differ from the stored row with the same sequence."""
    keys = [quote_identifier(c) for c in business_keys]
    sequence = [quote_identifier(c) for c in sequence_columns]
    stored = [quote_identifier(c) for c in target.columns]
    same_row = " AND ".join(f"t.{c} = s.{c}" for c in [*keys, *sequence])
    same_values = " AND ".join(f"t.{c} <=> s.{c}" for c in stored if c not in keys)
    conflicts = (
        latest.alias("s")
        .join(target.alias("t"), f.expr(same_row))
        .filter(f"s.{quote_identifier(COL_IS_DELETE)} OR NOT ({same_values})")
        .select(*(f.col(f"s.{c}") for c in [*keys, *sequence]))
        .limit(MAX_REPORTED_VALUES)
        .collect()
    )
    if conflicts:
        raise DataValidationError(
            "Changes differ from the stored row with the same sequence, "
            f"e.g. {[r.asDict() for r in conflicts]}. {SAME_SEQUENCE_HINT}"
        )


def preview_latest(
    latest: DataFrame,
    target: DataFrame,
    business_keys: list[str],
    sequence_columns: list[str],
) -> DataFrame:
    """The rows that `merge_latest` would write. A deleted row has its stored values."""
    keys = [quote_identifier(c) for c in business_keys]
    is_new = f.expr(f"t.{keys[0]} IS NULL")
    is_delete = f.col(f"s.{quote_identifier(COL_IS_DELETE)}")
    is_newer = f.expr(newer_condition([quote_identifier(c) for c in sequence_columns]))
    same_key = f.expr(" AND ".join(f"t.{c} = s.{c}" for c in keys))
    joined = latest.alias("s").join(target.alias("t"), same_key, "left")
    changes = joined.filter(f.when(is_new, ~is_delete).otherwise(is_newer))
    return with_change_type(
        changes,
        f.when(is_new, INSERT).when(is_delete, DELETE).otherwise(UPDATE),
        {
            name: f.when(is_delete, f.col(f"t.{quote_identifier(name)}")).otherwise(
                f.col(f"s.{quote_identifier(name)}")
            )
            for name in target.columns
        },
    )


def newer_condition(sequence: list[str]) -> str:
    """Compare sequence columns in order; rows without a stored value are oldest."""
    condition = "FALSE"
    for column in reversed(sequence):
        condition = (
            f"(t.{column} IS NULL OR s.{column} > t.{column} "
            f"OR (s.{column} = t.{column} AND {condition}))"
        )
    return condition
