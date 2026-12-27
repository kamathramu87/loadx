"""Delta persistence for the SCD1 loader."""
from __future__ import annotations

from typing import TYPE_CHECKING
from uuid import uuid4

from loadx.utils.delta import quote_identifier, quote_table

if TYPE_CHECKING:
    from pyspark.sql import DataFrame, SparkSession


def merge_upsert(
    spark: SparkSession,
    source: DataFrame,
    target_table: str,
    business_keys: list[str],
) -> None:
    """Update changed rows and insert new keys in one atomic MERGE.

    Unchanged rows are not matched for update, so reloading the same data does not
    add them to the table's change data feed.
    """
    columns = [quote_identifier(c) for c in source.columns]
    keys = [quote_identifier(c) for c in business_keys]
    attributes = [c for c in columns if c not in keys]

    condition = " AND ".join(f"t.{c} = s.{c}" for c in keys)
    update = ""
    if attributes:
        unchanged = " AND ".join(f"t.{c} <=> s.{c}" for c in attributes)
        assignments = ", ".join(f"t.{c} = s.{c}" for c in attributes)
        update = f"WHEN MATCHED AND NOT ({unchanged}) THEN UPDATE SET {assignments} "
    names = ", ".join(columns)
    values = ", ".join(f"s.{c}" for c in columns)

    view = f"loadx_scd1_{uuid4().hex}"
    source.createOrReplaceTempView(view)
    try:
        spark.sql(
            f"MERGE INTO {quote_table(target_table)} AS t "  # noqa: S608 -- all identifiers are quoted
            f"USING {quote_identifier(view)} AS s ON {condition} "
            f"{update}"
            f"WHEN NOT MATCHED THEN INSERT ({names}) VALUES ({values})"
        ).collect()
    finally:
        spark.catalog.dropTempView(view)
