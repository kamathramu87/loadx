"""A checked load that can be previewed or written."""

from __future__ import annotations

from dataclasses import dataclass
from typing import TYPE_CHECKING

import pyspark.sql.functions as f

from loadx.exceptions import DataValidationError

if TYPE_CHECKING:
    from collections.abc import Callable

    from pyspark.sql import Column, DataFrame

    from loadx.summary import RowCounts

# Same name and similar values as Delta change data feed.
CHANGE_TYPE_COLUMN = "_change_type"
INSERT, UPDATE, DELETE = "insert", "update", "delete"


@dataclass(frozen=True)
class LoadPlan:
    """The result of checking a source against its table, with nothing written yet.

    `load()` and `preview()` start from the same plan, so they run the same checks.
    """

    preview: Callable[[], DataFrame]
    write: Callable[[], RowCounts]


def with_change_type(
    df: DataFrame,
    change_type: Column | str,
    columns: dict[str, Column] | None = None,
) -> DataFrame:
    """Put the change type in front of the columns, or of the named expressions."""
    names = df.columns if columns is None else list(columns)
    if CHANGE_TYPE_COLUMN in {name.lower() for name in names}:
        raise DataValidationError(
            f"preview() adds a column named {CHANGE_TYPE_COLUMN}, which the table "
            "already has"
        )
    if isinstance(change_type, str):
        change_type = f.lit(change_type)
    values = ["*"] if columns is None else [c.alias(n) for n, c in columns.items()]
    return df.select(change_type.alias(CHANGE_TYPE_COLUMN), *values)


def replacement_preview(target: DataFrame, rows: DataFrame) -> DataFrame:
    """Every row of the table as deleted, and its replacements as inserted."""
    return with_change_type(target, DELETE).unionByName(with_change_type(rows, INSERT))
