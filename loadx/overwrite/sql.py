"""Generate the overwrite load as Spark SQL instead of running it."""

from __future__ import annotations

from loadx.exceptions import ConfigurationError
from loadx.plan import CHANGE_TYPE_COLUMN, DELETE, INSERT
from loadx.utils import sql
from loadx.utils.delta import quote_identifier as q
from loadx.utils.delta import quote_table


def generate_overwrite_sql(
    source_table: str,
    target_table: str,
    columns: list[str],
    replace_where: str | None = None,
) -> sql.LoadSql:
    """Generate the SQL that replaces a Delta table, or a slice of it.

    The script gives the same table as `OverwriteLoader.load()`.

    Args:
        source_table: Unquoted name of the table or view holding the rows.
        target_table: Unquoted name of the table to write; its schema must exist.
        columns: Source columns to load. All columns of an existing table, in its order.
        replace_where: SQL condition choosing the rows to replace.
    """
    if replace_where is not None and not replace_where.strip():
        raise ConfigurationError("replace_where cannot be blank")
    source, target = quote_table(source_table), quote_table(target_table)
    sql.validate_columns(columns, [])
    names = ", ".join(q(c) for c in columns)
    failures = [
        ("source_rows = 0", "Source is empty"),
        (sql.other_types("source_types", "target_types"), sql.OTHER_TYPES_MESSAGE),
    ]
    failures.append(
        ("other_order", "Target has other columns than this script. Generate it again")
    )
    stats = "count(*) AS source_rows"
    if replace_where is not None:
        stats += f",\n    count_if(NOT coalesce(({replace_where}), false)) AS outside"
        failures.append(
            ("outside > 0", "Source has rows that do not match replace_where")
        )
    # INSERT OVERWRITE would keep partitions if the session has dynamic overwrites on,
    # and so would a condition of just `true`. This one is true for every row.
    every_row = f"{q(columns[0])} IS NULL OR {q(columns[0])} IS NOT NULL"
    # Spark accepts no column list here, so the values go in by position.
    into = f"INSERT INTO {target} REPLACE WHERE {replace_where or every_row}"
    steps = [
        f"""loadx_order_columns AS (
  SELECT typeof(struct(t.*)) <> typeof(struct({names})) AS other_order
  FROM (SELECT 1 AS loadx_one) LEFT JOIN {target} AS t ON false
)""",  # noqa: S608 -- all identifiers are quoted
        f"loadx_source_stats AS (\n  SELECT {stats}\n  FROM {source}\n)",  # noqa: S608 -- all identifiers are quoted
        *sql.type_columns(source, target, columns),
        f"loadx_rows AS (SELECT {names} FROM {source})",  # noqa: S608 -- all identifiers are quoted
    ]
    rows = f"WITH {sql.checked_rows(steps, failures, columns)}"
    condition = "" if replace_where is None else f" WHERE {replace_where}"
    return sql.LoadSql(
        create_table=sql.create_table_like(source, target, columns),
        write=f"{into}\n{rows}\nSELECT {names} FROM loadx_checked",
        preview=f"""{rows}
SELECT '{DELETE}' AS {CHANGE_TYPE_COLUMN}, {names} FROM {target}{condition}
UNION ALL
SELECT '{INSERT}', {names} FROM loadx_checked""",  # noqa: S608 -- all identifiers are quoted
    )
