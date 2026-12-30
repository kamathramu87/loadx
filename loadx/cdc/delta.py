"""Delta persistence for changes applied without history."""

from __future__ import annotations

from typing import TYPE_CHECKING
from uuid import uuid4

from loadx.cdc.config import COL_IS_DELETE
from loadx.cdc.transforms import MAX_REPORTED_VALUES, SAME_SEQUENCE_HINT
from loadx.exceptions import DataValidationError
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
    is_newer = _is_newer(sequence)
    assignments = ", ".join(f"t.{c} = s.{c}" for c in attributes)
    names = ", ".join(columns)
    values = ", ".join(f"s.{c}" for c in columns)

    view = f"loadx_cdc_{uuid4().hex}"
    latest.createOrReplaceTempView(view)
    try:
        same_sequence = " AND ".join(f"t.{c} = s.{c}" for c in sequence)
        same_values = " AND ".join(f"t.{c} <=> s.{c}" for c in attributes)
        conflicts = spark.sql(
            f"SELECT {', '.join(f's.{c}' for c in [*keys, *sequence])} "  # noqa: S608 -- all identifiers are quoted
            f"FROM {table} AS t JOIN {quote_identifier(view)} AS s "
            f"ON {on_keys} AND {same_sequence} "
            f"WHERE {is_delete} OR NOT ({same_values}) LIMIT {MAX_REPORTED_VALUES}"
        ).collect()
        if conflicts:
            raise DataValidationError(
                "Changes differ from the stored row with the same sequence, "
                f"e.g. {[r.asDict() for r in conflicts]}. {SAME_SEQUENCE_HINT}"
            )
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


def _is_newer(sequence: list[str]) -> str:
    """Compare sequence columns in order; rows without a stored value are oldest."""
    condition = "FALSE"
    for column in reversed(sequence):
        condition = (
            f"(t.{column} IS NULL OR s.{column} > t.{column} "
            f"OR (s.{column} = t.{column} AND {condition}))"
        )
    return condition
