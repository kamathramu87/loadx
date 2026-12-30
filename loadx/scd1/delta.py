"""Delta persistence for the SCD1 loader."""

from __future__ import annotations

from typing import TYPE_CHECKING
from uuid import uuid4

import pyspark.sql.functions as f

from loadx.plan import INSERT, UPDATE, with_change_type
from loadx.utils.delta import quote_identifier, quote_table
from loadx.utils.writes import merge

if TYPE_CHECKING:
    from pyspark.sql import DataFrame, SparkSession

    from loadx.summary import RowCounts


def merge_upsert(
    spark: SparkSession,
    source: DataFrame,
    target_table: str,
    business_keys: list[str],
    date_column: str | None = None,
) -> RowCounts:
    """Update changed rows and insert new keys in one atomic MERGE.

    Unchanged rows are not matched for update, so reloading the same data does not
    add them to the table's change data feed. With `date_column`, rows older than the
    stored row are skipped; a stored row without a date counts as oldest.
    """
    columns = [quote_identifier(c) for c in source.columns]
    condition, is_changed = _conditions(source.columns, business_keys, date_column)
    update = ""
    if is_changed is not None:
        keys = [quote_identifier(c) for c in business_keys]
        assignments = ", ".join(f"t.{c} = s.{c}" for c in columns if c not in keys)
        update = f"WHEN MATCHED AND {is_changed} THEN UPDATE SET {assignments} "
    names = ", ".join(columns)
    values = ", ".join(f"s.{c}" for c in columns)

    view = f"loadx_scd1_{uuid4().hex}"
    source.createOrReplaceTempView(view)
    try:
        return merge(
            spark,
            f"MERGE INTO {quote_table(target_table)} AS t "  # noqa: S608 -- all identifiers are quoted
            f"USING {quote_identifier(view)} AS s ON {condition} "
            f"{update}"
            f"WHEN NOT MATCHED THEN INSERT ({names}) VALUES ({values})",
        )
    finally:
        spark.catalog.dropTempView(view)


def preview_upsert(
    source: DataFrame,
    target: DataFrame,
    business_keys: list[str],
    date_column: str | None = None,
) -> DataFrame:
    """The rows that `merge_upsert` would update or insert."""
    condition, is_changed = _conditions(source.columns, business_keys, date_column)
    is_new = f.expr(f"t.{quote_identifier(business_keys[0])} IS NULL")
    # A join on aliases, because Spark Connect reads a temporary view only later on.
    joined = source.alias("s").join(target.alias("t"), f.expr(condition), "left")
    changes = joined.filter(is_new | f.expr(is_changed or "false"))
    return with_change_type(
        changes,
        f.when(is_new, INSERT).otherwise(UPDATE),
        {c: f.col(f"s.{quote_identifier(c)}") for c in target.columns},
    )


def _conditions(
    columns: list[str], business_keys: list[str], date_column: str | None
) -> tuple[str, str | None]:
    """When rows t and s have the same key, and when s then replaces t, if ever."""
    keys = [quote_identifier(c) for c in business_keys]
    attributes = [c for c in map(quote_identifier, columns) if c not in keys]
    same_key = " AND ".join(f"t.{c} = s.{c}" for c in keys)
    if not attributes:
        return same_key, None
    unchanged = " AND ".join(f"t.{c} <=> s.{c}" for c in attributes)
    is_changed = f"NOT ({unchanged})"
    if date_column is not None:
        # The stored type is the source's own, so strings are compared as dates.
        old, new = (
            f"try_cast({alias}.{quote_identifier(date_column)} AS TIMESTAMP_LTZ)"
            for alias in ("t", "s")
        )
        is_changed += f" AND ({old} IS NULL OR {new} >= {old})"
    return same_key, is_changed
