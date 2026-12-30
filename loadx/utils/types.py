"""Fit source columns to the types of an existing table, without losing values."""

from __future__ import annotations

from typing import TYPE_CHECKING

import pyspark.sql.functions as f
from pyspark.sql.types import (
    ArrayType,
    BooleanType,
    ByteType,
    DateType,
    DecimalType,
    DoubleType,
    FloatType,
    IntegerType,
    LongType,
    MapType,
    NullType,
    NumericType,
    ShortType,
    StringType,
    StructType,
    TimestampNTZType,
    TimestampType,
)

from loadx.exceptions import DataValidationError
from loadx.utils.delta import quote_identifier, sql_type

if TYPE_CHECKING:
    from collections.abc import Collection

    from pyspark.sql import DataFrame
    from pyspark.sql.types import DataType

_INTEGERS = (ByteType, ShortType, IntegerType, LongType)
_TIMES = (DateType, TimestampType, TimestampNTZType)


class _IncompatibleTypesError(Exception):
    """No value of the source type fits the table's type."""


def fit_to_table(
    df: DataFrame,
    table: StructType,
    keys: Collection[str],
    skip: Collection[str] = (),
) -> DataFrame:
    """Give the columns of `df` the types that they have in `table`.

    Struct fields are matched by name. Comparing or merging them by position would
    swap values, and values that the table stores differently would look changed in
    every load. Columns that the table lacks, and those in `skip`, stay as they are.

    Raises DataValidationError for types that cannot be converted and for values
    that would lose information, such as 10.7 in an integer column. Only fractions
    are rounded, to the precision of a decimal or float column, and never in `keys`,
    where two keys could become one. The rows are only read if a type differs in a
    way that not every value fits.
    """
    types = {field.name: field.dataType for field in table.fields}
    converted: dict[str, str] = {}
    checks: dict[str, str] = {}
    problems = []
    for field in df.schema.fields:
        name = field.name
        if name in skip or name not in types or _same(field.dataType, types[name]):
            continue
        try:
            converted[name], fits = _convert(
                quote_identifier(name),
                field.dataType,
                types[name],
                exact=name in keys,
            )
        except _IncompatibleTypesError:
            problems.append(_describe(name, field.dataType, types[name]))
            continue
        if fits is not None:
            checks[name] = fits
    if problems:
        raise DataValidationError(
            f"Source column types do not match the table: {'; '.join(problems)}"
        )
    if checks:
        _reject_lost_values(df, types, checks)
    if not converted:
        return df
    return df.select(
        *[
            (
                f.expr(converted[c]).alias(c)
                if c in converted
                else f.col(quote_identifier(c))
            )
            for c in df.columns
        ]
    )


def fit_for_write(df: DataFrame, table: StructType) -> DataFrame:
    """Give the rows of an append or overwrite the types of the table.

    Delta itself is no safe guard here: Delta 3 rejects other types, but Delta 4 may
    convert them and drop the fraction of 2.7 in an integer column. Like Delta, this
    fills in nulls for struct fields that the source lacks.

    Raises DataValidationError like `fit_to_table`.
    """
    types = {field.name: field.dataType for field in table.fields}
    if any(not _same(field.dataType, types[field.name]) for field in df.schema.fields):
        values = []
        for field in df.schema.fields:
            name = quote_identifier(field.name)
            filled = _fill_structs(name, field.dataType, types[field.name])
            values.append(f.expr(filled).alias(field.name))
        df = df.select(*values)
    return fit_to_table(df, table, keys=())


def _fill_structs(
    value: str, source: DataType, target: DataType, depth: int = 0
) -> str:
    """SQL that adds the struct fields missing in a value, at any depth, as nulls."""
    if _same(source, target):
        return value
    if isinstance(source, ArrayType) and isinstance(target, ArrayType):
        item = f"loadx_item_{depth}"
        element = _fill_structs(item, source.elementType, target.elementType, depth + 1)
        return value if element == item else f"transform({value}, {item} -> {element})"
    if not isinstance(source, StructType) or not isinstance(target, StructType):
        return value
    by_name = {field.name.lower(): field for field in source.fields}
    names = {field.name.lower() for field in target.fields}
    if len(by_name) != len(source.fields) or not by_name.keys() <= names:
        return value  # Rejected by fit_to_table
    parts = []
    for field in target.fields:
        found = by_name.get(field.name.lower())
        if found is None:
            part = f"CAST(NULL AS {sql_type(field.dataType)})"
        else:
            inner = f"{value}.{quote_identifier(found.name)}"
            part = _fill_structs(inner, found.dataType, field.dataType, depth)
        parts.append(f"{part} AS {quote_identifier(field.name)}")
    return f"CASE WHEN {value} IS NOT NULL THEN struct({', '.join(parts)}) END"


def _reject_lost_values(
    df: DataFrame, types: dict[str, DataType], checks: dict[str, str]
) -> None:
    """Fail if any value does not survive the conversion, naming one per column."""
    examples = df.agg(
        *[
            f.expr(
                f"max(CASE WHEN NOT ({fits}) THEN CAST({quote_identifier(c)} AS STRING) END)"
            ).alias(f"example_{i}")
            for i, (c, fits) in enumerate(checks.items())
        ]
    ).first()
    problems = [
        f"{_describe(c, df.schema[c].dataType, types[c])}, e.g. {example!r}"
        for c, example in zip(checks, examples or (), strict=True)
        if example is not None
    ]
    if problems:
        raise DataValidationError(
            f"Source has values that do not fit the table: {'; '.join(problems)}"
        )


def _describe(name: str, source: DataType, target: DataType) -> str:
    return f"{name!r} is {source.simpleString()}, the table has {target.simpleString()}"


def _same(source: DataType, target: DataType) -> bool:
    """Equal types with struct fields in the same order, ignoring nullability."""
    if isinstance(source, StructType) and isinstance(target, StructType):
        return source.names == target.names and all(
            _same(s.dataType, t.dataType)
            for s, t in zip(source.fields, target.fields, strict=True)
        )
    if isinstance(source, ArrayType) and isinstance(target, ArrayType):
        return _same(source.elementType, target.elementType)
    if isinstance(source, MapType) and isinstance(target, MapType):
        return _same(source.keyType, target.keyType) and _same(
            source.valueType, target.valueType
        )
    return source == target


def _convert(
    value: str, source: DataType, target: DataType, exact: bool = False, depth: int = 0
) -> tuple[str, str | None]:
    """SQL that converts a value, and SQL that is true if it fits.

    The second is None if every value fits.
    """
    if _same(source, target):
        return value, None
    if isinstance(source, StructType) and isinstance(target, StructType):
        return _convert_struct(value, source, target, exact, depth)
    if isinstance(source, ArrayType) and isinstance(target, ArrayType):
        item = f"loadx_item_{depth}"
        converted, fits = _convert(
            item, source.elementType, target.elementType, exact, depth + 1
        )
        return (
            f"transform({value}, {item} -> {converted})",
            fits and f"coalesce(forall({value}, {item} -> {fits}), true)",
        )
    if not _convertible(source, target):
        raise _IncompatibleTypesError
    converted = f"try_cast({value} AS {sql_type(target)})"
    if _always_fits(source, target):
        return converted, None
    fits = f"{converted} IS NOT NULL"
    if isinstance(source, StringType) and isinstance(target, DateType):
        # The cast would drop a time of day without an error.
        fits += (
            f" AND try_cast({value} AS TIMESTAMP_NTZ) "
            f"<=> CAST({converted} AS TIMESTAMP_NTZ)"
        )
    elif isinstance(source, StringType) and isinstance(target, DecimalType) and exact:
        # Compared as numbers, because 1.5 and 1.50 are the same key.
        wide = f"DECIMAL(38, {38 - target.precision + target.scale})"
        fits += f" AND try_cast({value} AS {wide}) <=> CAST({converted} AS {wide})"
    elif _needs_exact_value(source, target, exact):
        fits = f"try_cast({converted} AS {sql_type(source)}) <=> {value}"
    return converted, f"({value} IS NULL OR {fits})"


def _convert_struct(
    value: str, source: StructType, target: StructType, exact: bool, depth: int
) -> tuple[str, str | None]:
    by_name = {field.name.lower(): field for field in source.fields}
    names = {field.name.lower() for field in target.fields}
    if by_name.keys() != names or len(by_name) != len(source.fields):
        raise _IncompatibleTypesError
    parts = []
    checks = []
    for field in target.fields:
        found = by_name[field.name.lower()]
        converted, fits = _convert(
            f"{value}.{quote_identifier(found.name)}",
            found.dataType,
            field.dataType,
            exact,
            depth,
        )
        parts.append(f"{converted} AS {quote_identifier(field.name)}")
        if fits is not None:
            checks.append(fits)
    # Without the CASE, a null struct would become a struct of nulls.
    return (
        f"CASE WHEN {value} IS NOT NULL THEN struct({', '.join(parts)}) END",
        " AND ".join(checks) or None,
    )


def _convertible(source: DataType, target: DataType) -> bool:
    if isinstance(source, NullType):
        return True
    simple = (StringType, NumericType, BooleanType, *_TIMES)
    if isinstance(source, StringType) or isinstance(target, StringType):
        return isinstance(source, simple) and isinstance(target, simple)
    return any(
        isinstance(source, family) and isinstance(target, family)
        for family in (NumericType, _TIMES)
    )


def _always_fits(source: DataType, target: DataType) -> bool:
    """Whether every value survives, so that the rows need not be checked."""
    if isinstance(source, NullType) or isinstance(target, StringType):
        return True
    if isinstance(source, _INTEGERS) and isinstance(target, _INTEGERS):
        return _INTEGERS.index(type(source)) <= _INTEGERS.index(type(target))
    if isinstance(target, DoubleType):
        return isinstance(source, ByteType | ShortType | IntegerType | FloatType)
    if isinstance(source, DecimalType) and isinstance(target, DecimalType):
        return (
            source.scale <= target.scale
            and source.precision - source.scale <= target.precision - target.scale
        )
    return False


def _needs_exact_value(source: DataType, target: DataType, exact: bool) -> bool:
    """Whether converting back must give the same value.

    This finds dropped fractions, times of day, leading zeros of text and digits of
    integers too large for a float.
    """
    if isinstance(source, StringType):
        return isinstance(target, _INTEGERS)
    if isinstance(source, _INTEGERS) and isinstance(target, FloatType | DoubleType):
        return True
    return exact or isinstance(target, (*_INTEGERS, *_TIMES))
