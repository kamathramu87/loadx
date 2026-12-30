"""Generate the append load as Spark SQL instead of running it."""

from __future__ import annotations

from loadx.plan import CHANGE_TYPE_COLUMN, INSERT
from loadx.utils import sql
from loadx.utils.delta import quote_identifier as q
from loadx.utils.delta import quote_table


def generate_append_sql(
    source_table: str, target_table: str, columns: list[str]
) -> sql.LoadSql:
    """Generate the SQL that adds the rows of source_table to a Delta table.

    The script gives the same table as `AppendLoader.load()`.

    Args:
        source_table: Unquoted name of the table or view holding the rows.
        target_table: Unquoted name of the table to write; its schema must exist.
        columns: Source columns to load.
    """
    source, target = quote_table(source_table), quote_table(target_table)
    sql.validate_columns(columns, [])
    names = ", ".join(q(c) for c in columns)
    steps = [
        *sql.type_columns(source, target, columns),
        f"loadx_rows AS (SELECT {names} FROM {source})",  # noqa: S608 -- all identifiers are quoted
    ]
    failures = [
        (sql.other_types("source_types", "target_types"), sql.OTHER_TYPES_MESSAGE)
    ]
    rows = f"WITH {sql.checked_rows(steps, failures, columns)}"
    return sql.LoadSql(
        create_table=sql.create_table_like(source, target, columns),
        write=f"INSERT INTO {target} ({names})\n{rows}\nSELECT {names} FROM loadx_checked",
        preview=f"{rows}\nSELECT '{INSERT}' AS {CHANGE_TYPE_COLUMN}, {names} FROM loadx_checked",
    )
