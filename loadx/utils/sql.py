"""Building blocks for the generated SQL scripts, shared by the strategies.

A script cannot look at the data before it writes, so its checks are part of the query
that supplies the rows. A failed check raises an error that starts with "loadx:".
"""

from __future__ import annotations

import re
from dataclasses import dataclass, replace
from typing import TYPE_CHECKING, TypeVar

from loadx.exceptions import ConfigurationError, DataValidationError
from loadx.plan import CHANGE_TYPE_COLUMN, DELETE, INSERT, UPDATE
from loadx.utils.delta import quote_identifier as q
from loadx.utils.delta import sql_type

if TYPE_CHECKING:
    from pyspark.sql.types import StructType


@dataclass(frozen=True)
class LoadSql:
    """The SQL of one load. `str()` gives the complete load script.

    Attributes:
        create_table: Creates the target Delta table, empty, if it is missing.
        write: Checks the data and writes it in one atomic statement.
        preview: Read-only query with the same checks. Returns the rows that `write`
            would insert, update or delete. The target table must exist.
    """

    create_table: str
    write: str
    preview: str

    def __post_init__(self) -> None:
        # A step with the name of the table would be read in its place.
        table = re.match(r"CREATE TABLE IF NOT EXISTS `(\w+)` ", self.create_table)
        steps = re.findall(r"\b(loadx_\w+) AS \(", self.write)
        if table and table[1].lower() in steps:
            raise ConfigurationError(
                f"The table name {table[1]!r} is reserved for a step of the script. "
                "Add its schema to the name"
            )

    @property
    def statements(self) -> list[str]:
        """The load statements in the order they must run."""
        return [self.create_table, self.write]

    def __str__(self) -> str:
        return (
            f"-- 1. Create the target table if it is missing\n{self.create_table};\n\n"
            f"-- 2. Check the data, then write it\n{self.write};"
        )


S = TypeVar("S", bound=LoadSql)
# Stands for the rows of a table's function in a script that contains its query.
INPUT = "loadx_input"


def with_query(script: S, query: str, schema: StructType) -> S:
    """Put the query of `INPUT` into a script that reads from that name."""
    empty = ", ".join(
        f"CAST(NULL AS {sql_type(field.dataType)}) AS {q(field.name)}"
        for field in schema.fields
    )
    return replace(
        script,
        create_table=script.create_table.replace(
            "\nSELECT", f"\nWITH {INPUT} AS (SELECT {empty})\nSELECT", 1
        ),
        write=script.write.replace("WITH ", f"WITH {INPUT} AS (\n{query}\n),\n", 1),
        preview=script.preview.replace("WITH ", f"WITH {INPUT} AS (\n{query}\n),\n", 1),
    )


def string(value: str) -> str:
    return "'" + value.replace("\\", "\\\\").replace("'", "\\'") + "'"


def comparable_type(name: str) -> str:
    """SQL for a type name that is equal for types whose values have equal hashes.

    The script cannot convert columns, as it is written without knowing their types.
    """
    integer = f"regexp_replace({name}, '^(tinyint|smallint|int|bigint)$', 'integer')"
    return f"regexp_replace({integer}, '^decimal.[0-9]+', 'decimal')"


def other_types(source: str, target: str) -> str:
    """Whether two arrays of type names differ. An untyped null fits every type."""
    return (
        f"exists(zip_with({source}, {target}, (s, t) -> s <> 'void' "
        f"AND {comparable_type('s')} <> {comparable_type('t')}), x -> x)"
    )


OTHER_TYPES_MESSAGE = "Source columns have other types than the target, or struct fields in another order. Cast them in the source"


def type_columns(source: str, target: str, columns: list[str]) -> list[str]:
    """CTEs with the types of `columns` on both sides, for `other_types`."""
    types = f"array({', '.join(f'typeof({q(c)})' for c in columns)})"
    # Joined on false, a table without rows has its types too.
    return [
        f"""loadx_{side}_columns AS (
  SELECT {types} AS {side}_types
  FROM (SELECT 1 AS loadx_one) LEFT JOIN {table} ON false
)"""  # noqa: S608 -- all identifiers are quoted
        for side, table in (("source", source), ("target", target))
    ]


def status(failures: list[tuple[str, str]]) -> str:
    """An expression that is 'ok', or raises the message of the first failure."""
    cases = "\n".join(
        f"    WHEN {condition} THEN raise_error({string('loadx: ' + message)})"
        for condition, message in failures
    )
    return f"CASE\n{cases}\n    ELSE 'ok'\n  END"


def checked_rows(
    steps: list[str], failures: list[tuple[str, str]], columns: list[str]
) -> str:
    """CTEs ending in loadx_checked: the rows of loadx_rows once every check passed.

    `steps` are CTEs, of which each one named in `loadx_*_stats` or `loadx_*_columns`
    has a single row with values for the failure conditions.
    """
    names = [step.split(" AS (", 1)[0] for step in steps]
    single = [n for n in names if n.endswith(("_stats", "_columns"))]
    select = ", ".join(f"r.{q(c)}" for c in columns)
    ctes = ",\n".join(steps)
    return f"""{ctes},
loadx_checks AS (
  SELECT {status(failures)} AS status
  FROM {" CROSS JOIN ".join(single)}
),
-- The second part never has rows. It makes the checks run if there is nothing to load.
loadx_checked AS (
  SELECT {select}
  FROM loadx_rows AS r CROSS JOIN (SELECT 1 FROM loadx_checks WHERE status = 'ok')
  UNION ALL
  SELECT {select}
  FROM (SELECT 1 FROM loadx_checks WHERE status <> 'ok') LEFT JOIN loadx_rows AS r ON false
)"""  # noqa: S608 -- all identifiers are quoted


def create_table_like(source: str, target: str, columns: list[str]) -> str:
    return f"""CREATE TABLE IF NOT EXISTS {target} USING DELTA AS
SELECT {", ".join(q(c) for c in columns)}
FROM {source}
WHERE false"""  # noqa: S608 -- all identifiers are quoted


def duplicate_target_keys(target: str, keys: str) -> str:
    """CTE counting keys with several rows, which one source row would all update."""
    return f"""loadx_target_stats AS (
  SELECT count(*) AS duplicated FROM (
    SELECT 1 FROM {target} GROUP BY {keys} HAVING count(*) > 1
  )
)"""  # noqa: S608 -- all identifiers are quoted


DUPLICATE_TARGET_FAILURE = (
    "duplicated > 0",
    "Target has more than one row for a business key",
)


def change_type(is_new: str, is_delete: str = "false") -> str:
    return (
        f"CASE WHEN {is_new} THEN '{INSERT}' WHEN {is_delete} THEN '{DELETE}' "
        f"ELSE '{UPDATE}' END AS {CHANGE_TYPE_COLUMN}"
    )


def validate_columns(columns: list[str], required: list[str]) -> None:
    missing = [c for c in required if c not in columns]
    if missing:
        raise DataValidationError(f"Missing required columns: {missing}")
    duplicates = sorted({c for c in columns if columns.count(c) > 1})
    if duplicates:
        raise ConfigurationError(f"Duplicate columns: {duplicates}")
    reserved = [
        c
        for c in columns
        if c.lower() == CHANGE_TYPE_COLUMN
        or c.lower().startswith(("loadx_", "_loadx_"))
    ]
    if reserved:
        raise DataValidationError(
            f"Source columns use names reserved for the script: {reserved}. Rename them."
        )
