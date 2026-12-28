"""Delta table helpers shared by the load strategies."""
from __future__ import annotations

from typing import TYPE_CHECKING

from pyspark.sql.types import ArrayType, MapType, StructType

from loadx.exceptions import ConfigurationError, DataValidationError

if TYPE_CHECKING:
    from pyspark.sql.types import DataType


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
    """Require the same column names in any order, because schemas never evolve."""
    missing_in_target = sorted(set(source) - set(target))
    missing_in_source = sorted(set(target) - set(source))
    if missing_in_target or missing_in_source:
        raise DataValidationError(
            "Source and target columns differ. "
            f"Missing in target: {missing_in_target}. "
            f"Missing in source: {missing_in_source}"
        )
