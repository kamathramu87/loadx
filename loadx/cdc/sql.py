"""Generate change feed loads as Spark SQL instead of running them."""

from __future__ import annotations

from typing import TYPE_CHECKING

from loadx.cdc.config import (
    COL_IS_DELETE,
    DEFAULT_OPERATION_COLUMN,
    CDCFeed,
)
from loadx.cdc.delta import newer_condition
from loadx.cdc.transforms import SAME_SEQUENCE_HINT
from loadx.exceptions import DataValidationError
from loadx.scd2 import transforms as t
from loadx.scd2.config import (
    COL_DELETED,
    COL_ORIG_INSERT_DATE,
    COL_ORIG_VALID_FROM,
    OPEN_END_DATE,
    SCD2Config,
    ValidityEnd,
    ValidityType,
)
from loadx.scd2.sql import SqlBuilder, validate_script_columns
from loadx.utils import sql
from loadx.utils.delta import quote_identifier as q
from loadx.utils.delta import quote_table

if TYPE_CHECKING:
    from datetime import datetime

    from loadx.cdc.config import CDCOperations
    from loadx.scd2.config import SCD2ColumnNames
    from loadx.scd2.sql import SCD2Sql


def generate_cdc_scd1_sql(
    source_table: str,
    target_table: str,
    columns: list[str],
    business_keys: list[str] | str,
    sequence_columns: list[str] | str,
    operation_column: str = DEFAULT_OPERATION_COLUMN,
    operations: CDCOperations | None = None,
    non_copy_fields: list[str] | None = None,
) -> sql.LoadSql:
    """Generate the SQL that applies a change feed and keeps the current rows only.

    The script gives the same table as `CDCLoader.load_scd1()`, which describes the
    other parameters.

    Args:
        source_table: Unquoted name of the table or view holding the change records.
        target_table: Unquoted name of the table to write; its schema must exist.
        columns: Columns of the source, including the operation column.
    """
    feed = CDCFeed.create(
        business_keys,
        sequence_columns,
        operation_column,
        operations,
        non_copy_fields,
    )
    stored = _stored_columns(columns, feed)
    source, target = quote_table(source_table), quote_table(target_table)
    keys = [q(c) for c in feed.business_keys]
    sequence = [q(c) for c in feed.sequence_columns]
    names = ", ".join(q(c) for c in stored)
    others = [q(c) for c in stored if c not in feed.business_keys]
    same_key = " AND ".join(f"t.{c} = s.{c}" for c in keys)
    same_sequence = " AND ".join(f"t.{c} = s.{c}" for c in sequence)
    same_values = " AND ".join(f"t.{c} <=> s.{c}" for c in others)
    newest_first = ", ".join(f"{c} DESC" for c in sequence)
    steps = [
        _feed_stats(source, feed),
        _changes(source, feed, stored),
        _conflicts(feed),
        f"""loadx_rows AS (
  SELECT {names}, {COL_IS_DELETE} FROM (
    SELECT *, row_number() OVER (PARTITION BY {", ".join(keys)} ORDER BY {newest_first}) AS loadx_rank
    FROM loadx_records
  )
  WHERE loadx_rank = 1
)""",  # noqa: S608 -- all identifiers are quoted
        sql.duplicate_target_keys(target, ", ".join(keys)),
        f"""loadx_same_stats AS (
  SELECT count(*) AS changed_rows
  FROM loadx_rows AS s JOIN {target} AS t ON {same_key} AND {same_sequence}
  WHERE s.{COL_IS_DELETE} OR NOT ({same_values})
)""",  # noqa: S608 -- all identifiers are quoted
        *sql.type_columns("loadx_rows", target, stored),
    ]
    failures = [
        *_feed_failures(feed),
        sql.DUPLICATE_TARGET_FAILURE,
        (sql.other_types("source_types", "target_types"), sql.OTHER_TYPES_MESSAGE),
        (
            "changed_rows > 0",
            f"Changes differ from the stored row with the same sequence. {SAME_SEQUENCE_HINT}",
        ),
    ]
    query = f"WITH {sql.checked_rows(steps, failures, [*stored, COL_IS_DELETE])}"
    is_newer = newer_condition(sequence)
    is_delete = f"s.{COL_IS_DELETE}"
    is_new = f"t.{keys[0]} IS NULL"
    assignments = ",\n  ".join(f"t.{c} = s.{c}" for c in others)
    values = ", ".join(f"s.{q(c)}" for c in stored)
    # A deleted row is shown with the values it had.
    shown = ", ".join(
        f"CASE WHEN {is_delete} THEN t.{q(c)} ELSE s.{q(c)} END AS {q(c)}"
        for c in stored
    )
    return sql.LoadSql(
        create_table=sql.create_table_like(source, target, stored),
        write=f"""MERGE INTO {target} AS t
USING (
{query}
SELECT * FROM loadx_checked
) AS s
ON {same_key}
WHEN MATCHED AND {is_newer} AND {is_delete} THEN DELETE
WHEN MATCHED AND {is_newer} THEN UPDATE SET
  {assignments}
WHEN NOT MATCHED AND NOT {is_delete} THEN INSERT ({names})
  VALUES ({values})""",  # noqa: S608 -- all identifiers are quoted
        preview=f"""{query}
SELECT {sql.change_type(is_new, is_delete)}, {shown}
FROM loadx_checked AS s LEFT JOIN {target} AS t ON {same_key}
WHERE CASE WHEN {is_new} THEN NOT {is_delete} ELSE {is_newer} END
ORDER BY {", ".join(f"s.{c}" for c in keys)}""",  # noqa: S608 -- all identifiers are quoted
    )


def generate_cdc_scd2_sql(
    source_table: str,
    target_table: str,
    columns: list[str],
    business_keys: list[str] | str,
    sequence_columns: list[str] | str,
    operation_column: str = DEFAULT_OPERATION_COLUMN,
    operations: CDCOperations | None = None,
    ignore_columns: list[str] | None = None,
    non_copy_fields: list[str] | None = None,
    open_end_date: datetime | None = OPEN_END_DATE,
    scd_columns: SCD2ColumnNames | dict[str, str] | None = None,
    enable_latest_record_flag: bool = False,
    validity_type: ValidityType | str = ValidityType.TIMESTAMP,
    validity_end: ValidityEnd | str = ValidityEnd.EXCLUSIVE,
    last_snapshot: int | None = None,
) -> SCD2Sql:
    """Generate the SQL that applies a change feed and keeps every version.

    The script gives the same table as `CDCLoader.load_scd2()`, which describes the
    other parameters.

    Args:
        source_table: Unquoted name of the table or view holding the change records.
        target_table: Unquoted name of the table to write; its schema must exist.
        columns: Columns of the source, including the operation column.
        last_snapshot: For a table first loaded with `SCD2Loader`, its last snapshot
            date in microseconds since 1970. Changes up to then are skipped. SQL
            cannot look it up, so it is fixed in the script.
    """
    feed = CDCFeed.create(
        business_keys,
        sequence_columns,
        operation_column,
        operations,
        non_copy_fields,
    )
    config = SCD2Config.create(
        business_keys=feed.business_keys,
        date_column=feed.sequence_columns[0],
        ignore_columns=ignore_columns,
        open_end_date=open_end_date,
        scd_columns=scd_columns,
        enable_latest_record_flag=enable_latest_record_flag,
        validity_type=validity_type,
        validity_end=validity_end,
    )
    t.validate_config(config)
    stored = [
        c for c in _stored_columns(columns, feed) if c not in feed.sequence_columns[1:]
    ]
    validate_script_columns(stored, config)
    return _FeedSqlBuilder(
        source_table, target_table, stored, config, feed, last_snapshot
    ).build()


def _stored_columns(columns: list[str], feed: CDCFeed) -> list[str]:
    """Columns without the operation and `non_copy_fields`, once all are valid."""
    unknown = [c for c in feed.non_copy_fields if c not in columns]
    if unknown:
        raise DataValidationError(f"non_copy_fields not found in source: {unknown}")
    kept = [c for c in columns if c not in feed.non_copy_fields]
    sql.validate_columns(
        kept, [*feed.business_keys, *feed.sequence_columns, feed.operation_column]
    )
    return [c for c in kept if c != feed.operation_column]


def _operation(feed: CDCFeed) -> str:
    return f"lower(trim(CAST({q(feed.operation_column)} AS STRING)))"


def _is_one_of(value: str, options: tuple[str, ...]) -> str:
    if not options:
        return "false"
    return f"{value} IN ({', '.join(sql.string(o) for o in options)})"


def _feed_stats(source: str, feed: CDCFeed, extra: str = "") -> str:
    operation = _operation(feed)
    known = (
        *feed.operations.upsert,
        *feed.operations.delete,
        *feed.operations.ignore,
    )
    is_used = f"NOT {_is_one_of(operation, feed.operations.ignore)}"
    has_null = " OR ".join(
        f"{q(c)} IS NULL" for c in [*feed.business_keys, *feed.sequence_columns]
    )
    return f"""loadx_source_stats AS (
  SELECT
    count_if({operation} IS NULL OR NOT {_is_one_of(operation, known)}) AS unknown_operations,
    count_if({is_used} AND ({has_null})) AS null_rows{extra}
  FROM {source}
)"""  # noqa: S608 -- all identifiers are quoted


def _feed_failures(feed: CDCFeed) -> list[tuple[str, str]]:
    return [
        (
            "unknown_operations > 0",
            f"Unknown values in operation column {feed.operation_column}. Describe your feed with CDCOperations",
        ),
        ("null_rows > 0", "Changes have nulls in business keys or sequence columns"),
        (
            "conflicts > 0",
            "Different changes have the same business key and sequence. Add a column "
            "to sequence_columns that orders them",
        ),
    ]


def _changes(
    source: str, feed: CDCFeed, columns: list[str], date: str | None = None
) -> str:
    """Same as transforms.prepare_changes. Deletes keep only keys and sequence.

    `date` replaces the first sequence column.
    """
    operation = _operation(feed)
    is_delete = _is_one_of(operation, feed.operations.delete)
    identity = {*feed.business_keys, *feed.sequence_columns}

    def value(name: str) -> str:
        if date is not None and name == feed.sequence_columns[0]:
            return f"{date} AS {q(name)}"
        if name in identity:
            return q(name)
        return f"CASE WHEN NOT {is_delete} THEN {q(name)} END AS {q(name)}"

    return f"""-- Deletes keep only their keys and sequence
loadx_records AS (
  SELECT DISTINCT {", ".join(map(value, columns))}, {is_delete} AS {COL_IS_DELETE}
  FROM {source}
  WHERE NOT {_is_one_of(operation, feed.operations.ignore)}
)"""  # noqa: S608 -- all identifiers are quoted


def _conflicts(feed: CDCFeed) -> str:
    identity = ", ".join(q(c) for c in [*feed.business_keys, *feed.sequence_columns])
    return f"""loadx_conflict_stats AS (
  SELECT count(*) AS conflicts FROM (
    SELECT 1 FROM loadx_records GROUP BY {identity} HAVING count(*) > 1
  )
)"""  # noqa: S608 -- all identifiers are quoted


class _FeedSqlBuilder(SqlBuilder):
    """The SCD2 script for change records, which mark deletes themselves.

    Unlike snapshots, each change is compared with the history of its own key, as in
    `transforms.add_target_versions`.
    """

    def __init__(
        self,
        source_table: str,
        target_table: str,
        columns: list[str],
        config: SCD2Config,
        feed: CDCFeed,
        last_snapshot: int | None,
    ) -> None:
        super().__init__(source_table, target_table, columns, config)
        self.feed = feed
        self.last_snapshot = last_snapshot

    def _source_steps(self) -> str:
        is_used = (
            f"NOT {_is_one_of(_operation(self.feed), self.feed.operations.ignore)}"
        )
        extra = f""",
    max(typeof({self.date})) AS date_type,
    count_if({self.date} IS NOT NULL AND {self._parsed_date} IS NULL) AS bad_dates,
    count_if({is_used} AND {self._parsed_date} <> date_trunc('DAY', {self._parsed_date})) AS times_of_day,
    count_if({is_used} AND {self._parsed_date} <> date_trunc('SECOND', {self._parsed_date})) AS fractions"""
        columns = [*self.columns, *self.feed.sequence_columns[1:]]
        sequence = ", ".join(f"{q(c)} DESC" for c in self.feed.sequence_columns)
        return f"""{_feed_stats(self.source, self.feed, extra)},
{_changes(self.source, self.feed, columns, self._parsed_date)},
{_conflicts(self.feed)},
-- The last change of each key at one time
loadx_feed AS (
  SELECT {self._column_list()}, {COL_IS_DELETE} AS {COL_DELETED} FROM (
    SELECT *, row_number() OVER (PARTITION BY {self.keys}, {self.date} ORDER BY {sequence}) AS loadx_rank
    FROM loadx_records
  )
  WHERE loadx_rank = 1
)"""  # noqa: S608 -- all identifiers are quoted

    def _source_failures(self) -> list[tuple[str, str]]:
        return [*self._date_failures(), *_feed_failures(self.feed)]

    def _date_order_failures(self) -> list[tuple[str, str]]:
        return [
            (
                "changed_rows > 0",
                f"Changes differ from the stored version with the same {self.config.date_column}. {SAME_SEQUENCE_HINT}",
            )
        ]

    def _resent(self) -> str:
        """Counts changes that contradict the version starting on the same date."""
        loaded = ""
        if self.last_snapshot is not None:
            loaded = (
                "\n  -- The table already covers everything up to its last snapshot"
                f"\n  WHERE f.{self.date} > timestamp_micros({self.last_snapshot})"
            )
        same_key = self._same_key("a", "d")
        return f"""loadx_key_history AS (
  SELECT
    {self.keys},
    max(CASE WHEN {self.is_active} THEN {self.valid_from} END) AS loadx_active_from,
    max(CASE WHEN NOT ({self.is_active}) THEN {self.valid_until} END) AS loadx_closed_at
  FROM {self.history}
  GROUP BY {self.keys}
),
loadx_dated AS (
  SELECT f.*, h.loadx_active_from, h.loadx_closed_at
  FROM loadx_feed AS f
  LEFT JOIN loadx_key_history AS h ON {self._same_key("f", "h")}{loaded}
),
loadx_resent AS (
  SELECT count(*) AS changed_rows
  FROM (
    SELECT {self.keys}, {COL_DELETED}, {self._row_hash()} AS loadx_new_hash
    FROM loadx_dated
    WHERE {self.date} = loadx_active_from
  ) AS d
  JOIN (
    SELECT {self.keys}, {self._row_hash()} AS loadx_old_hash
    FROM {self.history}
    WHERE {self.is_active}
  ) AS a ON {same_key}
  WHERE d.{COL_DELETED} OR loadx_new_hash <> loadx_old_hash
)"""  # noqa: S608 -- all identifiers are quoted

    def _events(self) -> str:
        """Newer changes, plus the active version of every key that they affect."""
        target_columns = self._column_list(self.valid_from)
        return f"""-- A version may start when the previous one closed
loadx_newer AS (
  SELECT {self._column_list()}, {COL_DELETED}
  FROM loadx_dated CROSS JOIN loadx_bounds
  WHERE coalesce({self.date} > loadx_active_from, true)
    AND coalesce({self.date} >= loadx_closed_at, true)
  UNION ALL
  -- Never has rows. It makes the checks run if no change is newer.
  SELECT {self._column_list()}, {COL_DELETED}
  FROM (SELECT 1 FROM loadx_checks WHERE status <> 'ok') LEFT JOIN loadx_dated ON false
),
loadx_events AS (
  SELECT
    {self._column_list()},
    CAST(NULL AS TIMESTAMP_LTZ) AS {COL_ORIG_VALID_FROM},
    CAST(NULL AS TIMESTAMP_LTZ) AS {COL_ORIG_INSERT_DATE},
    {COL_DELETED}
  FROM loadx_newer
  UNION ALL
  SELECT {target_columns}, {self.valid_from}, {q(self.names.insert_date)}, false
  FROM {self.history} AS a
  LEFT SEMI JOIN loadx_newer AS n ON {self._same_key("a", "n")}
  WHERE {self.is_active}
)"""  # noqa: S608 -- all identifiers are quoted

    def _same_key(self, left: str, right: str) -> str:
        return " AND ".join(
            f"{left}.{q(c)} = {right}.{q(c)}" for c in self.config.business_keys
        )
