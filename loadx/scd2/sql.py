"""Generate the SCD2 load as Spark SQL instead of running it.

The script gives the same table as `SCD2Loader.load()`. Reserved column names from
`config.py` are reused inside the query, so the same source columns are rejected.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import UTC
from typing import TYPE_CHECKING

from loadx.exceptions import ConfigurationError, DataValidationError
from loadx.scd2 import transforms as t
from loadx.scd2.config import (
    COL_DATE_LEAD,
    COL_DELETED,
    COL_NEXT_CHANGE,
    COL_NEXT_DATE_AVAILABLE,
    COL_ORIG_INSERT_DATE,
    COL_ORIG_VALID_FROM,
    COL_ROW_NUM,
    DEFAULT_DATE_COLUMN,
    OPEN_END_DATE,
    SQL_COLUMNS,
    UPSERT_FLAG_COLUMN,
    SCD2Config,
    SourceType,
    ValidityEnd,
    ValidityType,
)
from loadx.utils.delta import quote_identifier as q
from loadx.utils.delta import quote_table

if TYPE_CHECKING:
    from datetime import datetime

    from loadx.scd2.config import SCD2ColumnNames


@dataclass(frozen=True)
class SCD2Sql:
    """The SQL of one SCD2 load. `str()` gives the complete load script.

    Attributes:
        create_table: Creates the target Delta table, empty, if it is missing.
        merge: Checks the data and writes the changes in one atomic MERGE.
        preview: Read-only query with the same checks. Returns the rows that merge
            would write: `upsert_flag` is `I` for a new version and `U` for an
            existing version that it closes. The target table must exist.
    """

    create_table: str
    merge: str
    preview: str

    @property
    def statements(self) -> list[str]:
        """The load statements in the order they must run."""
        return [self.create_table, self.merge]

    def __str__(self) -> str:
        return (
            f"-- 1. Create the target table if it is missing\n{self.create_table};\n\n"
            "-- 2. Check the data, then close, insert and update versions\n"
            f"{self.merge};"
        )


def generate_scd2_sql(
    source_table: str,
    target_table: str,
    columns: list[str],
    business_keys: list[str] | str,
    date_column: str = DEFAULT_DATE_COLUMN,
    ignore_columns: list[str] | None = None,
    open_end_date: datetime | None = OPEN_END_DATE,
    scd_columns: SCD2ColumnNames | dict[str, str] | None = None,
    enable_latest_record_flag: bool = False,
    source_type: SourceType = SourceType.FULL,
    validity_type: ValidityType | str = ValidityType.TIMESTAMP,
    validity_end: ValidityEnd | str = ValidityEnd.EXCLUSIVE,
) -> SCD2Sql:
    """Generate the SQL that loads source_table into an SCD2 Delta table.

    Needs no Spark session. The same script does the first load and all later ones.
    Invalid source or target data makes the merge and the preview fail with a message
    that starts with "loadx:", and nothing is written. Serialize writers to each target.

    Unlike `SCD2Loader.load()`, the script neither reads nor writes the table property
    loadx.last_snapshot_micros. A late snapshot that follows a load without any
    changes is therefore not rejected.

    Args:
        source_table: Unquoted name of the table or view holding the snapshots.
        target_table: Unquoted name of the SCD2 table; its schema must exist.
        columns: Source columns to load, including the business keys and
            date_column, spelled exactly as in the source. Use `spark.table(...).columns`
            and leave out columns that should not reach the target. Spark rejects
            the script if a column contains a map.
        business_keys: Columns that constitute the business key.
        date_column: Snapshot column of type date, timestamp, timestamp_ntz or string.
        ignore_columns: Columns whose changes do not create a new version.
        open_end_date: `valid_until` of active records.
        scd_columns: Override default SCD2 output column names.
        enable_latest_record_flag: Add a flag marking the latest record per key.
        source_type: ``"full"`` detects deletions between snapshots;
            ``"incremental"`` does not.
        validity_type: ``"timestamp"`` or ``"date"``, the type of `valid_from` and
            `valid_until`. Dates in date_column must then have no time of day.
        validity_end: ``"exclusive"`` when a closed version ends where the next one
            starts, ``"inclusive"`` when it ends one second earlier, or one day for
            dates. Use the same value for every load.

    Raises:
        BusinessKeysEmptyError: When no business keys are provided
        ConfigurationError: When parameters or table names are invalid
        DataValidationError: When columns are missing, unknown or reserved
    """
    config = SCD2Config.create(
        business_keys=business_keys,
        date_column=date_column,
        ignore_columns=ignore_columns,
        open_end_date=open_end_date,
        scd_columns=scd_columns,
        enable_latest_record_flag=enable_latest_record_flag,
        source_type=source_type,
        validity_type=validity_type,
        validity_end=validity_end,
    )
    t.validate_config(config)
    t.validate_required_columns(columns, config.business_keys, config.date_column)
    t.validate_column_names(columns, config)
    reserved = [c for c in columns if c.lower() in SQL_COLUMNS]
    if reserved:
        raise DataValidationError(
            f"Source columns use names reserved for the script: {reserved}. Rename them."
        )
    duplicates = sorted({c for c in columns if columns.count(c) > 1})
    if duplicates:
        raise ConfigurationError(f"Duplicate columns: {duplicates}")
    return _SqlBuilder(source_table, target_table, columns, config).build()


def _string(value: str) -> str:
    return "'" + value.replace("\\", "\\\\").replace("'", "\\'") + "'"


def _open_end(value: datetime | None) -> str:
    """Same rules as transforms.open_end_timestamp, as a SQL expression."""
    if value is None:
        return "CAST(NULL AS TIMESTAMP_LTZ)"
    if getattr(value, "tzinfo", None) is not None:
        value = value.astimezone(UTC)
    return f"CAST({_string(str(value))} AS TIMESTAMP_LTZ)"


def _comparable_type(name: str) -> str:
    """SQL for a type name that is equal for types whose values have equal hashes.

    The script cannot convert columns, as it is written without knowing their types.
    """
    integer = f"regexp_replace({name}, '^(tinyint|smallint|int|bigint)$', 'integer')"
    return f"regexp_replace({integer}, '^decimal.[0-9]+', 'decimal')"


class _SqlBuilder:
    def __init__(
        self,
        source_table: str,
        target_table: str,
        columns: list[str],
        config: SCD2Config,
    ) -> None:
        self.source = quote_table(source_table)
        self.target = quote_table(target_table)
        self.config = config
        self.names = config.scd_columns
        self.columns = columns
        self.date = q(config.date_column)
        self.keys = ", ".join(q(c) for c in config.business_keys)
        self.valid_from = q(self.names.valid_from)
        self.valid_until = q(self.names.valid_until)
        self.open_end = _open_end(config.open_end_date)
        self.is_active = f"{self.valid_until} <=> {self.open_end}"
        self.stored_type = (
            "DATE" if config.validity_type == ValidityType.DATE else "TIMESTAMP_LTZ"
        )
        self.is_inclusive = config.validity_end == ValidityEnd.INCLUSIVE
        self.converts_validity = not t.has_default_validity(config)
        # Where the query reads the target's rows from.
        self.history = "loadx_history" if self.converts_validity else self.target
        self.is_full = config.source_type == SourceType.FULL

    def build(self) -> SCD2Sql:
        changes = self._changes_query()
        return SCD2Sql(
            create_table=self._create_table(),
            merge=self._merge(changes),
            preview=f"{changes}\nORDER BY {self.keys}, {self.valid_from}",
        )

    def _column_list(self, date_expression: str | None = None) -> str:
        """Source columns in order, optionally with a new value for the date."""
        return ", ".join(
            (
                f"{date_expression} AS {self.date}"
                if date_expression and c == self.config.date_column
                else q(c)
            )
            for c in self.columns
        )

    @property
    def _parsed_date(self) -> str:
        return f"try_cast({self.date} AS TIMESTAMP_LTZ)"

    @property
    def _bounds(self) -> str:
        """Latest version start and latest snapshot known from the target rows."""
        return f"""SELECT
    max({self.valid_from}) AS last_valid_from,
    greatest(
      max({self.valid_from}),
      max(CASE WHEN NOT ({self.is_active}) THEN {self.valid_until} END)
    ) AS last_snapshot"""

    def _create_table(self) -> str:
        types = {
            self.names.valid_from: self.stored_type,
            self.names.valid_until: self.stored_type,
            self.names.row_hash: "STRING",
            self.names.insert_date: "TIMESTAMP_LTZ",
        }
        scd = ",\n  ".join(
            f"CAST(NULL AS {types.get(c, 'BOOLEAN')}) AS {q(c)}"
            for c in t.output_scd_columns(self.config)
        )
        return f"""CREATE TABLE IF NOT EXISTS {self.target} USING DELTA AS
SELECT
  {self._column_list(self._parsed_date)},
  {scd}
FROM {self.source}
WHERE false"""  # noqa: S608 -- all identifiers are quoted

    def _checks(self) -> str:
        """CTEs ending in loadx_bounds, which every later step reads.

        Bad data raises an error there. Filtering on the result also means that no
        rows could reach the merge if an engine skipped the error.
        """
        has_null = " OR ".join(
            f"{q(c)} IS NULL"
            for c in [*self.config.business_keys, self.config.date_column]
        )
        date = self.config.date_column
        failures = [
            ("source_rows = 0", "Source is empty"),
            (
                "date_type NOT IN ('date', 'timestamp', 'timestamp_ntz') AND date_type NOT LIKE 'string%'",
                f"{date} must be a date, timestamp, timestamp_ntz or string",
            ),
            ("null_rows > 0", f"Source has nulls in business keys or {date}"),
            ("bad_dates > 0", f"{date} has values that are not timestamps"),
            (
                "conflicts > 0",
                f"Source has different rows for the same business key and {date}",
            ),
            *self._validity_type_failures(),
            (
                "target_rows > 0 AND last_valid_from IS NULL",
                f"Target has no value in {self.names.valid_from}",
            ),
            (
                "unrecognised > 0",
                f"Target has active rows whose {self.names.valid_until} is not the open end date",
            ),
            (
                "duplicated > 0",
                "Target has more than one active row for a business key",
            ),
            (
                f"exists(zip_with(source_types, target_types, (s, t) -> s <> 'void' "
                f"AND {_comparable_type('s')} <> {_comparable_type('t')}), x -> x)",
                "Source columns have other types than the target, or struct fields in "
                "another order. Cast them in the source",
            ),
            (
                "same_end = 0 AND other_end > 0",
                "Versions in the target do not end the way validity_end "
                f"'{self.config.validity_end.value}' says",
            ),
            ("latest_snapshot < last_snapshot", "Source is older than the target"),
            (
                "changed_rows > 0",
                f"Source has other rows than the target for a {date} that was already loaded",
            ),
        ]
        step = -1 if self.is_inclusive else 1
        # loadx_history has timestamps only, but the default reads the target itself.
        by_days = (
            str(self.stored_type == "DATE").lower()
            if self.converts_validity
            else "typeof(closed.valid_until) = 'date'"
        )
        deleted = (
            f"coalesce({q(self.names.delete_flag)}, false)" if self.is_full else "false"
        )
        cases = "\n".join(
            f"    WHEN {condition} THEN raise_error({_string('loadx: ' + message)})"
            for condition, message in failures
        )
        return f"""{self._history()}loadx_source_stats AS (
  SELECT
    count(*) AS source_rows,
    max(typeof({self.date})) AS date_type,
    count_if({has_null}) AS null_rows,
    count_if({self.date} IS NOT NULL AND {self._parsed_date} IS NULL) AS bad_dates,
    count_if({self._parsed_date} <> date_trunc('DAY', {self._parsed_date})) AS times_of_day,
    count_if({self._parsed_date} <> date_trunc('SECOND', {self._parsed_date})) AS fractions,
    max({self._parsed_date}) AS latest_snapshot
  FROM {self.source}
),
loadx_conflicts AS (
  SELECT count(*) AS conflicts FROM (
    SELECT {self.keys}, {self.date}
    FROM (SELECT DISTINCT {self._column_list(self._parsed_date)} FROM {self.source})
    GROUP BY {self.keys}, {self.date}
    HAVING count(*) > 1
  )
),
loadx_target AS (
  {self._bounds},
    count(*) AS target_rows,
    count_if({q(self.names.active_flag)} AND NOT ({self.is_active})) AS unrecognised
  FROM {self.history}
),
-- Null if the table is empty
loadx_target_types AS (
  SELECT max(typeof({self.valid_from})) AS from_type, max(typeof({self.valid_until})) AS until_type
  FROM {self.target}
),
-- A version that was replaced, not deleted, ends where the next one starts
loadx_target_versions AS (
  SELECT
    count_if(active_rows > 1) AS duplicated,
    count_if(NOT closed.deleted AND closed.valid_until = active_from) AS same_end,
    count_if(NOT closed.deleted AND active_from =
      CASE WHEN {by_days} THEN date_add(closed.valid_until, {step})
        ELSE closed.valid_until + INTERVAL '{step}' SECOND END) AS other_end
  FROM (
    SELECT
      count_if({self.is_active}) AS active_rows,
      max(CASE WHEN {self.is_active} THEN {self.valid_from} END) AS active_from,
      max(CASE WHEN NOT ({self.is_active}) THEN struct(
        {self.valid_until} AS valid_until, {deleted} AS deleted
      ) END) AS closed
    FROM {self.history}
    GROUP BY {self.keys}
  )
),
{self._resent()},
loadx_source_columns AS (
  SELECT {self._types} AS source_types
  FROM (SELECT 1 AS loadx_one) LEFT JOIN {self.source} ON false
),
loadx_target_columns AS (
  SELECT {self._types} AS target_types
  FROM (SELECT 1 AS loadx_one) LEFT JOIN {self.target} ON false
),
loadx_checks AS (
  SELECT last_valid_from, last_snapshot, CASE
{cases}
    ELSE 'ok'
  END AS status
  FROM loadx_source_stats
  CROSS JOIN loadx_conflicts
  CROSS JOIN loadx_target
  CROSS JOIN loadx_target_types
  CROSS JOIN loadx_target_versions
  CROSS JOIN loadx_resent
  CROSS JOIN loadx_source_columns
  CROSS JOIN loadx_target_columns
),
loadx_bounds AS (
  SELECT last_valid_from, last_snapshot FROM loadx_checks WHERE status = 'ok'
)"""  # noqa: S608 -- all identifiers are quoted

    @property
    def _types(self) -> str:
        """Column types as an array. Joined on false, a table without rows has them too."""
        types = ", ".join(
            f"typeof({q(c)})" for c in self.columns if c != self.config.date_column
        )
        return f"array({types})"

    def _resent(self) -> str:
        """Counts keys that differ from the target on the date of its newest version.

        Same rule as transforms._reject_changed_snapshot. The date is joined, because
        Delta cannot read a table through a scalar subquery inside a MERGE.
        """
        newest = "(SELECT last_valid_from AS loadx_date FROM loadx_target)"
        changed = "NOT (loadx_new_hash <=> loadx_old_hash)"
        if not self.is_full:
            changed += " AND loadx_new_hash IS NOT NULL"
        return f"""loadx_resent AS (
  -- Without any source row for that date there is nothing to compare
  SELECT CASE WHEN count(loadx_new_hash) > 0 THEN count_if({changed}) ELSE 0 END AS changed_rows
  FROM (
    SELECT max(loadx_new_hash) AS loadx_new_hash, max(loadx_old_hash) AS loadx_old_hash
    FROM (
      SELECT {self.keys}, {self._row_hash()} AS loadx_new_hash, CAST(NULL AS STRING) AS loadx_old_hash
      FROM {self.source} CROSS JOIN {newest}
      WHERE {self._parsed_date} = loadx_date
      UNION ALL
      SELECT {self.keys}, CAST(NULL AS STRING), {self._row_hash()}
      FROM {self.history} CROSS JOIN {newest}
      WHERE {self.valid_from} <= loadx_date
        AND ({self.is_active} OR {self.valid_until} > loadx_date)
    )
    GROUP BY {self.keys}
  )
)"""  # noqa: S608 -- all identifiers are quoted

    def _validity_type_failures(self) -> list[tuple[str, str]]:
        """Dates finer than the validity columns, and columns of the other type."""
        failures = []
        unit = t.validity_unit(self.config)
        if unit is not None:
            finer = "times_of_day" if unit == "day" else "fractions"
            failures.append((f"{finer} > 0", t.too_precise_message(self.config)))
        types = f"{self.names.valid_from} or {self.names.valid_until}"
        if self.converts_validity:
            wanted = (
                "('date')"
                if self.stored_type == "DATE"
                else "('timestamp', 'timestamp_ntz')"
            )
            failures.append(
                (
                    f"from_type NOT IN {wanted} OR until_type NOT IN {wanted}",
                    f"Target has another type than {self.config.validity_type.value} "
                    f"in {types}",
                )
            )
        else:
            failures.append(
                (
                    "times_of_day > 0 AND (from_type = 'date' OR until_type = 'date')",
                    f"{self.config.date_column} has a time of day, but the target "
                    f"stores dates in {types}",
                )
            )
        return failures

    def _row_hash(self) -> str:
        """Same payload as transforms.apply_hash_columns, so stored hashes match."""
        excluded = {*self.config.business_keys, *(self.config.ignore_columns or [])}
        excluded.add(self.config.date_column)
        hashable = ", ".join(q(c) for c in sorted(self.columns) if c not in excluded)
        return f"""sha2(to_json(
      struct({hashable}),
      map(
        'ignoreNullFields', 'false',
        'timeZone', 'UTC',
        'timestampFormat', 'yyyy-MM-dd\\'T\\'HH:mm:ss.SSSSSSXXX',
        'timestampNTZFormat', 'yyyy-MM-dd\\'T\\'HH:mm:ss.SSSSSS'
      )
    ), 256)"""

    def _deletions(self) -> str:
        """Rows with a closing marker at the first snapshot where a key is missing."""
        if not self.is_full:
            return f"""loadx_events AS (
  SELECT *, false AS {COL_DELETED} FROM loadx_rows
)"""  # noqa: S608 -- no user input
        return f"""loadx_snapshots AS (
  SELECT
    {self.date} AS loadx_date,
    lead({self.date}) OVER (ORDER BY {self.date}) AS {COL_NEXT_DATE_AVAILABLE}
  FROM (SELECT DISTINCT {self.date} FROM loadx_rows)
),
loadx_presence AS (
  SELECT
    r.*,
    s.{COL_NEXT_DATE_AVAILABLE},
    lead(r.{self.date}) OVER (
      PARTITION BY {self._qualified_keys("r")} ORDER BY r.{self.date}
    ) AS {COL_DATE_LEAD}
  FROM loadx_rows AS r
  JOIN loadx_snapshots AS s ON r.{self.date} = s.loadx_date
),
-- A key missing from the next snapshot gets a deleted marker on that date
loadx_events AS (
  SELECT {self._column_list()}, {COL_ORIG_VALID_FROM}, {COL_ORIG_INSERT_DATE}, false AS {COL_DELETED}
  FROM loadx_presence
  UNION ALL
  SELECT {self._column_list(COL_NEXT_DATE_AVAILABLE)}, {COL_ORIG_VALID_FROM}, {COL_ORIG_INSERT_DATE}, true
  FROM loadx_presence
  WHERE {COL_NEXT_DATE_AVAILABLE} IS DISTINCT FROM {COL_DATE_LEAD}
)"""  # noqa: S608 -- all identifiers are quoted

    def _qualified_keys(self, alias: str) -> str:
        return ", ".join(f"{alias}.{q(c)}" for c in self.config.business_keys)

    def _output(self) -> tuple[list[str], str]:
        """Output column names and the select list that produces them."""
        names = self.names
        values = {
            names.valid_from: self.valid_from,
            names.valid_until: self.valid_until,
            names.active_flag: self.is_active,
            names.delete_flag: "loadx_deleted_next",
            names.row_hash: q(names.row_hash),
            names.insert_date: (
                f"CASE WHEN {COL_ORIG_VALID_FROM} IS NULL THEN current_timestamp() ELSE {COL_ORIG_INSERT_DATE} END"
            ),
            names.latest_record_flag: f"{COL_ROW_NUM} = 1",
        }
        scd = t.output_scd_columns(self.config)
        select = [self._column_list(self.valid_from)]
        select += [f"{values[c]} AS {q(c)}" for c in scd]
        return [*self.columns, *scd], ",\n    ".join(select)

    def _changes(self) -> str:
        output, select = self._output()
        changes = f"""loadx_changes AS (
  SELECT
    {select},
    CASE WHEN {COL_ORIG_VALID_FROM} IS NULL THEN 'I' ELSE 'U' END AS {UPSERT_FLAG_COLUMN}
  FROM loadx_versions
  WHERE {COL_ORIG_VALID_FROM} IS NULL OR NOT ({self.is_active})
)"""  # noqa: S608 -- all identifiers are quoted
        if not self.config.enable_latest_record_flag:
            return self._write_validity(changes, "SELECT * FROM loadx_changes")
        # A reappearing key takes the latest flag from its last closed version.
        latest = self.names.latest_record_flag
        previous = ", ".join(
            f"false AS {q(c)}" if c == latest else q(c) for c in output
        )
        same_key = " AND ".join(
            f"p.{q(c)} = c.{q(c)}" for c in self.config.business_keys
        )
        query = f"""SELECT * FROM loadx_changes
UNION ALL
SELECT {previous}, 'U'
FROM {self.history} AS p
LEFT SEMI JOIN (SELECT * FROM loadx_changes WHERE {UPSERT_FLAG_COLUMN} = 'I') AS c
  ON {same_key}
WHERE {q(latest)} AND NOT ({self.is_active})"""  # noqa: S608 -- all identifiers are quoted
        return self._write_validity(changes, query)

    def _shift(self, value: str, sign: str) -> str:
        """The next or previous second, or day for dates, if ends are inclusive."""
        if not self.is_inclusive:
            return value
        if self.stored_type == "DATE":
            return f"date_add({value}, {sign}1)"
        return f"{value} {sign or '+'} INTERVAL 1 SECOND"

    def _history(self) -> str:
        """Same as transforms.read_validity: a CTE with the target's rows."""
        if not self.converts_validity:
            return ""
        output, _ = self._output()
        validity = (self.names.valid_from, self.names.valid_until)
        others = ", ".join(q(c) for c in output if c not in validity)
        stored_open_end = f"CAST({self.open_end} AS {self.stored_type})"
        next_start = self._shift(self.valid_until, "")
        return f"""-- Target rows, with each version ending when the next one starts
loadx_history AS (
  SELECT
    {others},
    CAST({self.valid_from} AS TIMESTAMP_LTZ) AS {self.valid_from},
    CASE WHEN {self.valid_until} <=> {stored_open_end} THEN {self.open_end}
      ELSE CAST({next_start} AS TIMESTAMP_LTZ) END AS {self.valid_until}
  FROM {self.target}
),
"""  # noqa: S608 -- all identifiers are quoted

    def _write_validity(self, changes: str, query: str) -> str:
        """Same as transforms.write_validity, applied to the final query."""
        if not self.converts_validity:
            return f"{changes}\n{query}"
        output, _ = self._output()
        stored = f"CAST({self.valid_until} AS {self.stored_type})"
        values = {
            self.names.valid_from: f"CAST({self.valid_from} AS {self.stored_type})",
            self.names.valid_until: f"CASE WHEN {self.is_active} THEN {stored} ELSE {self._shift(stored, '-')} END",
        }
        select = ",\n  ".join(
            f"{values[c]} AS {q(c)}" if c in values else q(c)
            for c in [*output, UPSERT_FLAG_COLUMN]
        )
        return f"""{changes},
loadx_output AS (
{query}
)
SELECT
  {select}
FROM loadx_output"""  # noqa: S608 -- all identifiers are quoted

    def _changes_query(self) -> str:
        """The rows to write, used by both the merge and the preview."""
        row_hash = q(self.names.row_hash)
        source_columns = ", ".join(f"s.{q(c)}" for c in self.columns)
        target_columns = ", ".join(
            (
                f"b.last_valid_from AS {self.date}"
                if c == self.config.date_column
                else f"t.{q(c)}"
            )
            for c in self.columns
        )
        by_key = f"PARTITION BY {self.keys} ORDER BY {self.date}"
        row_number = (
            f",\n    row_number() OVER (PARTITION BY {self.keys} ORDER BY {self.date} DESC) AS {COL_ROW_NUM}"
            if self.config.enable_latest_record_flag
            else ""
        )
        return f"""WITH {self._checks()},
loadx_source AS (
  SELECT DISTINCT {self._column_list(self._parsed_date)}
  FROM {self.source}
),
-- New snapshots, plus the active version of every key in the target
loadx_rows AS (
  SELECT
    {source_columns},
    CAST(NULL AS TIMESTAMP_LTZ) AS {COL_ORIG_VALID_FROM},
    CAST(NULL AS TIMESTAMP_LTZ) AS {COL_ORIG_INSERT_DATE}
  FROM loadx_source AS s
  CROSS JOIN loadx_bounds AS b
  WHERE b.last_valid_from IS NULL
    OR (s.{self.date} > b.last_valid_from AND s.{self.date} >= b.last_snapshot)
  UNION ALL
  SELECT {target_columns}, t.{self.valid_from}, t.{q(self.names.insert_date)}
  FROM {self.history} AS t
  CROSS JOIN loadx_bounds AS b
  WHERE t.{self.is_active}
),
{self._deletions()},
loadx_hashed AS (
  SELECT
    *,
    {self._row_hash()} AS {row_hash}
  FROM loadx_events
),
loadx_compared AS (
  SELECT
    *,
    lag(struct({row_hash}, {COL_DELETED})) OVER ({by_key})
      IS DISTINCT FROM struct({row_hash}, {COL_DELETED}) AS loadx_is_change
  FROM loadx_hashed
),
-- Each version ends where the next change of the same key starts
loadx_timeline AS (
  SELECT
    *,
    lead({self.date}) OVER ({by_key}) AS {COL_NEXT_CHANGE},
    coalesce(lead({COL_DELETED}) OVER ({by_key}), false) AS loadx_deleted_next
  FROM loadx_compared
  WHERE loadx_is_change
),
loadx_versions AS (
  SELECT
    *,
    coalesce({COL_ORIG_VALID_FROM}, {self.date}) AS {self.valid_from},
    coalesce({COL_NEXT_CHANGE}, {self.open_end}) AS {self.valid_until}{row_number}
  FROM loadx_timeline
  WHERE NOT {COL_DELETED}
),
{self._changes()}"""  # noqa: S608 -- all identifiers are quoted

    def _merge(self, changes: str) -> str:
        output, _ = self._output()
        match = "\n  AND ".join(
            f"t.{q(c)} = s.{q(c)}"
            for c in [*self.config.business_keys, self.names.valid_from]
        )
        assignments = ",\n  ".join(f"t.{q(c)} = s.{q(c)}" for c in output)
        return f"""MERGE INTO {self.target} AS t
USING (
{changes}
) AS s
ON {match}
WHEN MATCHED AND s.{UPSERT_FLAG_COLUMN} = 'U' THEN UPDATE SET
  {assignments}
WHEN NOT MATCHED AND s.{UPSERT_FLAG_COLUMN} = 'I' THEN INSERT
  ({", ".join(q(c) for c in output)})
  VALUES ({", ".join(f"s.{q(c)}" for c in output)})"""  # noqa: S608 -- all identifiers are quoted
