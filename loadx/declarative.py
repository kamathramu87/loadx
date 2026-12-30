"""Declare a table's key and write strategy on the function that returns its rows."""

from __future__ import annotations

import inspect
from enum import StrEnum
from functools import update_wrapper
from typing import TYPE_CHECKING, Any, Generic, ParamSpec

from loadx.append.loader import AppendLoader
from loadx.cdc.loader import CDCLoader
from loadx.exceptions import BusinessKeysEmptyError, ConfigurationError
from loadx.overwrite.loader import OverwriteLoader
from loadx.scd1.loader import SCD1Loader
from loadx.scd2.loader import SCD2Loader
from loadx.utils.delta import quote_table

if TYPE_CHECKING:
    from collections.abc import Callable

    from pyspark.sql import DataFrame

    from loadx.summary import LoadSummary

P = ParamSpec("P")


class WriteStrategy(StrEnum):
    """How `loadx.table` writes rows. The plain strings work too.

    Attributes:
        SCD1: Update rows in place, with `SCD1Loader.load()`.
        SCD2: Keep every version, with `SCD2Loader.load()`.
        OVERWRITE: Replace the table or part of it, with `OverwriteLoader.load()`.
        APPEND: Add rows and keep the existing ones, with `AppendLoader.load()`.
        CDC_SCD1: Apply a change feed without history, with `CDCLoader.load_scd1()`.
        CDC_SCD2: Apply a change feed with history, with `CDCLoader.load_scd2()`.
    """

    SCD1 = "scd1"
    SCD2 = "scd2"
    OVERWRITE = "overwrite"
    APPEND = "append"
    CDC_SCD1 = "cdc_scd1"
    CDC_SCD2 = "cdc_scd2"


_LOADERS: dict[WriteStrategy, tuple[type, str]] = {
    WriteStrategy.SCD1: (SCD1Loader, "load"),
    WriteStrategy.SCD2: (SCD2Loader, "load"),
    WriteStrategy.OVERWRITE: (OverwriteLoader, "load"),
    WriteStrategy.APPEND: (AppendLoader, "load"),
    WriteStrategy.CDC_SCD1: (CDCLoader, "load_scd1"),
    WriteStrategy.CDC_SCD2: (CDCLoader, "load_scd2"),
}
# Set by `loadx.table` itself, so they are not options.
_OWN_PARAMETERS = ("self", "df_src", "df_changes", "target_table", "business_keys")


class Table(Generic[P]):
    """A function that returns rows, with the table they are written to.

    Created by `loadx.table`. Calling it runs the function and returns its DataFrame
    without writing anything, which is useful in tests. `preview()` returns the rows that
    a load would write, and `load()` writes the table.
    """

    def __init__(
        self,
        function: Callable[P, DataFrame],
        name: str,
        primary_key: list[str] | None,
        write_strategy: WriteStrategy,
        options: dict[str, Any],
    ) -> None:
        self.name = name
        self.primary_key = primary_key
        self.write_strategy = write_strategy
        self.options = options
        self._function = function
        update_wrapper(self, function)

    def __call__(self, *args: P.args, **kwargs: P.kwargs) -> DataFrame:
        """Return the function's DataFrame without writing it."""
        return self._function(*args, **kwargs)

    def load(self, *args: P.args, **kwargs: P.kwargs) -> LoadSummary:
        """Run the function, write its rows and return what the load wrote.

        Arguments are passed to the function. Raises the errors of the loader that
        the write strategy uses.
        """
        summary: LoadSummary = self._run("load", self._function(*args, **kwargs))
        return summary

    def preview(self, *args: P.args, **kwargs: P.kwargs) -> DataFrame:
        """Run the function and return the rows that `load()` would write.

        Nothing is written. The column `_change_type` holds `insert`, `update` or
        `delete` for each row. Arguments are passed to the function.
        """
        changes: DataFrame = self._run("preview", self._function(*args, **kwargs))
        return changes

    def _run(self, action: str, rows: DataFrame) -> Any:
        """Call the loader's method for "load" or "preview"."""
        # Not isinstance: Spark Connect has a DataFrame class of its own.
        if not hasattr(rows, "sparkSession"):
            raise ConfigurationError(
                f"The function for table {self.name!r} must return a Spark DataFrame, "
                f"got {type(rows).__name__}"
            )
        loader, method = _LOADERS[self.write_strategy]
        options = dict(self.options)
        if self.primary_key is not None:
            options["business_keys"] = self.primary_key
        run = getattr(loader(rows.sparkSession), method.replace("load", action))
        return run(rows, self.name, **options)


def table(
    *,
    name: str,
    write_strategy: WriteStrategy | str,
    primary_key: list[str] | str | None = None,
    **options: Any,
) -> Callable[[Callable[P, DataFrame]], Table[P]]:
    """Declare the table that a function's DataFrame is written to.

    Decorating a function only checks the declaration. Call `load()` on the result
    to run the function and write the table.

    Args:
        name: Unquoted table, schema.table, or catalog.schema.table name. The table is
            created by the first load; its schema must exist.
        write_strategy: `"scd1"`, `"scd2"`, `"overwrite"`, `"append"`,
            `"cdc_scd1"` or `"cdc_scd2"`. See `WriteStrategy`.
        primary_key: Column(s) that uniquely identify a row, called `business_keys` in
            the loaders. Required by every strategy except `"overwrite"` and
            `"append"`, which do not use a key and reject one.
        **options: Any other parameter of the loader method that the strategy uses,
            such as `date_column` for `"scd2"` or `sequence_columns` for `"cdc_scd1"`.

    Returns:
        A decorator that turns the function into a `Table`

    Raises:
        BusinessKeysEmptyError: When the strategy needs a primary key and has none
        ConfigurationError: When the table name, strategy or an option is invalid, or
            a required option is missing

    Example:
        ```python
        import loadx

        @loadx.table(
            name="gold.dim_employee",
            primary_key="employee_id",
            write_strategy="scd2",
        )
        def dim_employee():
            return spark.table("staging.employee")

        dim_employee.load()
        ```
    """
    quote_table(name)
    strategy = _parse_strategy(write_strategy)
    keys = [primary_key] if isinstance(primary_key, str) else primary_key
    _validate_primary_key(strategy, keys)
    _validate_options(strategy, options)

    def decorate(function: Callable[P, DataFrame]) -> Table[P]:
        if inspect.isgeneratorfunction(function):
            raise ConfigurationError(
                f"The function for table {name!r} must return one DataFrame. "
                "Use return instead of yield"
            )
        return Table(function, name, keys, strategy, options)

    return decorate


def _parse_strategy(value: WriteStrategy | str) -> WriteStrategy:
    try:
        return WriteStrategy(value)
    except ValueError:
        valid = [strategy.value for strategy in WriteStrategy]
        raise ConfigurationError(
            f"Unknown write_strategy {value!r}. Valid strategies are {valid}"
        ) from None


def _loader_parameters(strategy: WriteStrategy) -> dict[str, inspect.Parameter]:
    loader, method = _LOADERS[strategy]
    return dict(inspect.signature(getattr(loader, method)).parameters)


def _validate_primary_key(strategy: WriteStrategy, keys: list[str] | None) -> None:
    uses_key = "business_keys" in _loader_parameters(strategy)
    if uses_key and not keys:
        raise BusinessKeysEmptyError
    if not uses_key and keys is not None:
        raise ConfigurationError(
            f"write_strategy {strategy.value!r} does not use a primary_key"
        )


def _validate_options(strategy: WriteStrategy, options: dict[str, Any]) -> None:
    valid = {
        name: parameter
        for name, parameter in _loader_parameters(strategy).items()
        if name not in _OWN_PARAMETERS
    }
    unknown = [name for name in options if name not in valid]
    if unknown:
        raise ConfigurationError(
            f"Unknown options for write_strategy {strategy.value!r}: {unknown}. "
            f"Valid options are {list(valid)}"
        )
    missing = [
        name
        for name, parameter in valid.items()
        if parameter.default is inspect.Parameter.empty and name not in options
    ]
    if missing:
        raise ConfigurationError(
            f"write_strategy {strategy.value!r} needs these options: {missing}"
        )
