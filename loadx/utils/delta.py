"""Delta table helpers shared by the load strategies."""

from __future__ import annotations

from typing import TYPE_CHECKING

import pyspark.sql.functions as f
from pyspark.sql.types import ArrayType, MapType, NullType, StructType

from loadx.exceptions import ConfigurationError, DataValidationError

if TYPE_CHECKING:
    from pyspark.sql import DataFrame, SparkSession
    from pyspark.sql.types import DataType, StructField


def quote_identifier(name: str) -> str:
    """Quote a literal Spark identifier, including embedded backticks."""
    return "`" + name.replace("`", "``") + "`"


def quote_table(name: str) -> str:
    """Accept an unquoted table, schema.table, or catalog.schema.table name."""
    parts = name.split(".")
    if not 1 <= len(parts) <= 3 or any(not p.strip() or "`" in p for p in parts):
        raise ConfigurationError(f"{name!r} must be an unquoted table identifier")
    return ".".join(quote_identifier(p) for p in parts)


def validate_no_map_columns(schema: StructType) -> None:
    """Reject maps at any depth: Spark cannot compare them or remove duplicates."""
    map_columns = [c.name for c in schema.fields if _contains_map(c.dataType)]
    if map_columns:
        raise DataValidationError(
            f"Map columns cannot be compared for changes: {map_columns}. "
            "Convert them to structs, arrays or JSON strings."
        )


def _contains_map(data_type: DataType) -> bool:
    if isinstance(data_type, ArrayType):
        return _contains_map(data_type.elementType)
    if isinstance(data_type, StructType):
        return any(_contains_map(field.dataType) for field in data_type.fields)
    return isinstance(data_type, MapType)


def validate_same_columns(source: list[str], target: list[str]) -> None:
    """Require the same column names in any order."""
    missing_in_target = sorted(set(source) - set(target))
    missing_in_source = sorted(set(target) - set(source))
    if missing_in_target or missing_in_source:
        raise DataValidationError(
            "Source and target columns differ. "
            f"Missing in target: {missing_in_target}. "
            f"Missing in source: {missing_in_source}"
        )


def select_columns(df: DataFrame, names: list[str]) -> DataFrame:
    """Select columns by their literal names, which may contain dots."""
    return df.select(*(f.col(quote_identifier(name)) for name in names))


def new_columns(source: StructType, target: list[str]) -> list[StructField]:
    """Source fields that the target table does not have."""
    fields = [field for field in source.fields if field.name not in target]
    # Delta ignores case, so it could not add these.
    lowered = {name.lower() for name in target}
    other_case = [field.name for field in fields if field.name.lower() in lowered]
    if other_case:
        raise DataValidationError(
            f"Source columns differ from table columns only in case: {other_case}. "
            "Rename them to match the table."
        )
    untyped = [field.name for field in fields if isinstance(field.dataType, NullType)]
    if untyped:
        raise DataValidationError(
            f"New columns hold only untyped nulls: {untyped}. Cast them to a type."
        )
    return fields


def with_empty_columns(df: DataFrame, fields: list[StructField]) -> DataFrame:
    """The table as it will look once `fields` are added.

    Lets a load finish its checks before it changes the table.
    """
    for field in fields:
        df = df.withColumn(field.name, f.lit(None).cast(field.dataType))
    return df


def add_columns(
    spark: SparkSession, target_table: str, fields: list[StructField]
) -> None:
    """Add columns at the end of a table. Its existing rows get nulls."""
    if not fields:
        return
    columns = ", ".join(
        f"{quote_identifier(field.name)} {sql_type(field.dataType)}" for field in fields
    )
    spark.sql(
        f"ALTER TABLE {quote_table(target_table)} ADD COLUMNS ({columns})"
    ).collect()


def sql_type(data_type: DataType) -> str:
    """SQL type with quoted field names, which `simpleString()` leaves unquoted."""
    if isinstance(data_type, ArrayType):
        return f"ARRAY<{sql_type(data_type.elementType)}>"
    if isinstance(data_type, StructType):
        fields = ", ".join(
            f"{quote_identifier(field.name)}: {sql_type(field.dataType)}"
            for field in data_type.fields
        )
        return f"STRUCT<{fields}>"
    return data_type.simpleString()
