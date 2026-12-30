"""Delta writes that report how many rows they changed.

A MERGE returns its counts. Other writes only leave them in the table's history, where
loadx finds its own entry by a tag, as other writers may add entries at the same time.
"""

from __future__ import annotations

import logging
from typing import TYPE_CHECKING, Any
from uuid import uuid4

from loadx.summary import RowCounts

if TYPE_CHECKING:
    from pyspark.sql import DataFrame, DataFrameWriter, Row, SparkSession

logger = logging.getLogger(__name__)

USER_METADATA_CONFIG = "spark.databricks.delta.commitInfo.userMetadata"
# Entries to search, in case others write to the table right after the load.
MAX_HISTORY_ENTRIES = 100


def merge(spark: SparkSession, statement: str) -> RowCounts:
    """Run a MERGE statement."""
    rows = spark.sql(statement).collect()
    counts = rows[0].asDict() if rows else {}
    return RowCounts(
        inserted=_count(counts, "num_inserted_rows"),
        updated=_count(counts, "num_updated_rows"),
        deleted=_count(counts, "num_deleted_rows"),
    )


def create_table(spark: SparkSession, df: DataFrame, table: str) -> RowCounts:
    """Write a new table. Fails if it exists, so its first version is this write."""
    # Spark Connect runtimes may reject the "errorifexists" alias.
    df.write.format("delta").mode("error").saveAsTable(table)
    for entry in _history(spark, table, MAX_HISTORY_ENTRIES):
        if entry["version"] == 0:
            return RowCounts(_metric(entry, "numOutputRows"), 0, 0, version=0)
    return RowCounts(updated=0, deleted=0)


def append(spark: SparkSession, df: DataFrame, table: str) -> RowCounts:
    """Add rows to an existing table."""
    before = _history(spark, table, 1)
    entry = _write_tagged(df, df.write.format("delta").mode("append"), table)
    if entry is not None:
        inserted = _metric(entry, "numOutputRows")
        return RowCounts(inserted, 0, 0, version=entry["version"])
    # Delta may skip the write if there are no rows.
    after = _history(spark, table, 1)
    if before and after and before[0]["version"] == after[0]["version"]:
        return RowCounts(0, 0, 0)
    return RowCounts(updated=0, deleted=0)


def overwrite(
    spark: SparkSession, df: DataFrame, table: str, replace_where: str | None
) -> RowCounts:
    """Replace the rows of an existing table, or those matching a condition."""
    writer = df.write.format("delta").mode("overwrite")
    if replace_where is None:
        # A session set to dynamic mode would keep partitions absent from the source.
        writer = writer.option("partitionOverwriteMode", "static")
    else:
        writer = writer.option("replaceWhere", replace_where)
    entry = _write_tagged(df, writer, table)
    if entry is None:
        return RowCounts(updated=0)
    inserted = _metric(entry, "numOutputRows")
    if replace_where is not None and inserted is not None:
        # The output also has the kept rows of the files that were rewritten.
        copied = _metric(entry, "numCopiedRows")
        inserted = None if copied is None else inserted - copied
    deleted = _metric(entry, "numDeletedRows")
    return RowCounts(inserted, 0, deleted, version=entry["version"])


def _write_tagged(df: DataFrame, writer: DataFrameWriter, table: str) -> Row | None:
    """Write to a table and return the history entry of that write, if it is known."""
    # The write uses the settings of this session, which may not be the loader's.
    spark = df.sparkSession
    tag = None
    if not _has_own_metadata(spark):
        tag = f"loadx:{uuid4().hex}"
        writer = writer.option("userMetadata", tag)
    writer.saveAsTable(table)
    if tag is None:
        return None
    entries = _history(spark, table, MAX_HISTORY_ENTRIES)
    return next((entry for entry in entries if entry["userMetadata"] == tag), None)


def _has_own_metadata(spark: SparkSession) -> bool:
    """Whether the session adds its own text to commits, which a tag would replace."""
    try:
        return bool(spark.conf.get(USER_METADATA_CONFIG, None))
    except Exception as error:  # noqa: BLE001 -- each runtime has its own errors
        # Databricks serverless does not support the setting, so it cannot be in use.
        # After any other error it may be, and then the text must stay as it is.
        return "CONFIG_NOT_AVAILABLE" not in str(error)


def _history(spark: SparkSession, table: str, limit: int) -> list[Row]:
    """The newest history entries, or none if they cannot be read.

    An error here must not fail a load whose rows are already written: a job that
    repeats the load could then store them twice.
    """
    try:
        return (
            spark.sql(f"DESCRIBE HISTORY {table} LIMIT {limit}")
            .select("version", "userMetadata", "operationMetrics")
            .collect()
        )
    except Exception:
        logger.warning(
            "Could not read the history of %s, so row counts are unknown",
            table,
            exc_info=True,
        )
        return []


def _metric(entry: Row, name: str) -> int | None:
    return _count(entry["operationMetrics"] or {}, name)


def _count(values: dict[str, Any], name: str) -> int | None:
    value = str(values.get(name))
    return int(value) if value.isdigit() else None
