"""Generate the SCD1 load as Spark SQL instead of running it."""

from __future__ import annotations

from loadx.exceptions import BusinessKeysEmptyError, ConfigurationError
from loadx.scd1.delta import conditions
from loadx.utils import sql
from loadx.utils.delta import quote_identifier as q
from loadx.utils.delta import quote_table


def generate_scd1_sql(
    source_table: str,
    target_table: str,
    columns: list[str],
    business_keys: list[str] | str,
    date_column: str | None = None,
) -> sql.LoadSql:
    """Generate the SQL that updates changed rows and inserts new keys.

    The script gives the same table as `SCD1Loader.load()`.

    Args:
        source_table: Unquoted name of the table or view holding the rows.
        target_table: Unquoted name of the table to write; its schema must exist.
        columns: Source columns to load, including the business keys and date_column.
        business_keys: Column(s) that uniquely identify a row.
        date_column: Keeps the newest row of each key by this column.
    """
    keys = [business_keys] if isinstance(business_keys, str) else business_keys
    if not keys:
        raise BusinessKeysEmptyError
    if date_column in keys:
        raise ConfigurationError(
            f"date_column {date_column!r} cannot also be a business key"
        )
    dates = [] if date_column is None else [date_column]
    sql.validate_columns(columns, [*keys, *dates])

    source, target = quote_table(source_table), quote_table(target_table)
    names = ", ".join(q(c) for c in columns)
    key_names = ", ".join(q(c) for c in keys)
    has_null_key = " OR ".join(f"{q(c)} IS NULL" for c in keys)
    stats = f"count(*) AS source_rows,\n    count_if({has_null_key}) AS null_keys"
    failures = [
        ("source_rows = 0", "Source is empty"),
        ("null_keys > 0", "Source has nulls in business keys"),
    ]
    rows = f"SELECT DISTINCT {names} FROM {source}"  # noqa: S608 -- all identifiers are quoted
    conflict = "Source has different rows for the same business key"
    if date_column is not None:
        date = f"try_cast({q(date_column)} AS TIMESTAMP_LTZ)"
        stats += f",\n    count_if({date} IS NULL) AS bad_dates,\n    max(typeof({q(date_column)})) AS date_type"
        failures += [
            (
                "date_type NOT IN ('date', 'timestamp', 'timestamp_ntz') AND date_type NOT LIKE 'string%'",
                f"{date_column} must be a date, timestamp, timestamp_ntz or string",
            ),
            (
                "bad_dates > 0",
                f"{date_column} has nulls or values that are not timestamps",
            ),
        ]
        rows = f"""SELECT {names} FROM (
    SELECT *, rank() OVER (PARTITION BY {key_names} ORDER BY {date} DESC) AS loadx_rank
    FROM ({rows})
  )
  WHERE loadx_rank = 1"""  # noqa: S608 -- all identifiers are quoted
        conflict += f" and newest {date_column}"
    failures += [
        ("conflicts > 0", conflict),
        sql.DUPLICATE_TARGET_FAILURE,
        (sql.other_types("source_types", "target_types"), sql.OTHER_TYPES_MESSAGE),
    ]
    steps = [
        f"loadx_source_stats AS (\n  SELECT\n    {stats}\n  FROM {source}\n)",
        f"loadx_rows AS (\n  {rows}\n)",
        f"""loadx_conflict_stats AS (
  SELECT count(*) AS conflicts FROM (
    SELECT 1 FROM loadx_rows GROUP BY {key_names} HAVING count(*) > 1
  )
)""",  # noqa: S608 -- all identifiers are quoted
        sql.duplicate_target_keys(target, key_names),
        *sql.type_columns(source, target, columns),
    ]
    query = f"WITH {sql.checked_rows(steps, failures, columns)}"
    same_key, is_changed = conditions(columns, keys, date_column)
    update = ""
    if is_changed is not None:
        assignments = ",\n  ".join(
            f"t.{q(c)} = s.{q(c)}" for c in columns if c not in keys
        )
        update = f"WHEN MATCHED AND {is_changed} THEN UPDATE SET\n  {assignments}\n"
    values = ", ".join(f"s.{q(c)}" for c in columns)
    is_new = f"t.{q(keys[0])} IS NULL"
    return sql.LoadSql(
        create_table=sql.create_table_like(source, target, columns),
        write=f"""MERGE INTO {target} AS t
USING (
{query}
SELECT {names} FROM loadx_checked
) AS s
ON {same_key}
{update}WHEN NOT MATCHED THEN INSERT ({names})
  VALUES ({values})""",  # noqa: S608 -- all identifiers are quoted
        preview=f"""{query}
SELECT {sql.change_type(is_new)}, {values}
FROM loadx_checked AS s LEFT JOIN {target} AS t ON {same_key}
WHERE {is_new} OR ({is_changed or "false"})
ORDER BY {", ".join(f"s.{q(c)}" for c in keys)}""",  # noqa: S608 -- all identifiers are quoted
    )
