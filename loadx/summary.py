"""What a load wrote, as returned by every `load()`."""

from __future__ import annotations

import time
from dataclasses import dataclass, field
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    import logging

    from pyspark.sql import DataFrame, SparkSession


@dataclass(frozen=True)
class RowCounts:
    """Rows changed by one write. None means unknown."""

    inserted: int | None = None
    updated: int | None = None
    deleted: int | None = None
    version: int | None = None


@dataclass(frozen=True, eq=False)
class LoadSummary:
    """What a load wrote to its table.

    Counts are rows of the table, not of the source. Rows that a merge leaves unchanged
    do not count, but an overwrite counts every row it replaces, even with the same
    values. The counts come from Delta, so the source is not read again. A count is None
    if Delta did not report it, which never means zero.

    Attributes:
        table_name: The table that was loaded.
        rows_inserted: Rows added. For SCD2, these are new versions.
        rows_updated: Rows changed in place. For SCD2, these are mostly versions that
            were closed, because their key changed or was deleted.
        rows_deleted: Rows removed from the table. Always 0 for SCD2, which closes
            versions instead. Unknown when `OverwriteLoader` or `full_history` replaces
            a whole table.
        version: Delta version that the load wrote, or None if it wrote nothing or the
            version is unknown. Merges into an existing table do not report it.
        duration_seconds: Time that `load()` took.
        table: The complete table after the load. Spark reads it only when it is used.
    """

    table_name: str
    rows_inserted: int | None
    rows_updated: int | None
    rows_deleted: int | None
    version: int | None
    duration_seconds: float
    table: DataFrame = field(repr=False)


def summarize(
    spark: SparkSession,
    table: str,
    target_table: str,
    counts: RowCounts,
    started: float,
    logger: logging.Logger,
) -> LoadSummary:
    """Log and return the summary. `table` is the quoted name of `target_table`."""
    summary = LoadSummary(
        table_name=target_table,
        rows_inserted=counts.inserted,
        rows_updated=counts.updated,
        rows_deleted=counts.deleted,
        version=counts.version,
        duration_seconds=round(time.perf_counter() - started, 3),
        table=spark.table(table),
    )
    logger.info("Loaded %s", summary)
    return summary
