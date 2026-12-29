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
    ) AS last_snapshot"""  # -- all identifiers are quoted

    def _create_table(self) -> str:
        types = {
            self.names.valid_from: "TIMESTAMP_LTZ",
            self.names.valid_until: "TIMESTAMP_LTZ",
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
WHERE false"""  # -- all identifiers are quoted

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
            ("latest_snapshot < last_snapshot", "Source is older than the target"),
            (
                "changed_rows > 0",
                f"Source has other rows than the target for a {date} that was already loaded",
            ),
        ]
        cases = "\n".join(
            f"    WHEN {condition} THEN raise_error({_string('loadx: ' + message)})"
            for condition, message in failures
        )
        return f"""loadx_source_stats AS (
  SELECT
    count(*) AS source_rows,
    max(typeof({self.date})) AS date_type,
    count_if({has_null}) AS null_rows,
    count_if({self.date} IS NOT NULL AND {self._parsed_date} IS NULL) AS bad_dates,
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
  FROM {self.target}
),
loadx_duplicates AS (
  SELECT count(*) AS duplicated FROM (
    SELECT {self.keys}
    FROM {self.target}
    WHERE {self.is_active}
    GROUP BY {self.keys}
    HAVING count(*) > 1
  )
),
{self._resent()},
loadx_types AS (
  SELECT
    {self._types(self.source)} AS source_types,
    {self._types(self.target)} AS target_types
),
loadx_checks AS (
  SELECT last_valid_from, last_snapshot, CASE
{cases}
    ELSE 'ok'
  END AS status
  FROM loadx_source_stats
  CROSS JOIN loadx_conflicts
  CROSS JOIN loadx_target
  CROSS JOIN loadx_duplicates
  CROSS JOIN loadx_resent
  CROSS JOIN loadx_types
),
loadx_bounds AS (
  SELECT last_valid_from, last_snapshot FROM loadx_checks WHERE status = 'ok'
)"""  # noqa: S608 -- all identifiers are quoted

    def _types(self, table: str) -> str:
        """Column types of a table as an array, also if it has no rows."""
        types = ", ".join(
            f"typeof({q(c)})" for c in self.columns if c != self.config.date_column
        )
        return (
            f"(SELECT array({types}) "  # noqa: S608 -- all identifiers are quoted
            f"FROM (SELECT 1 AS loadx_one) LEFT JOIN {table} ON false)"
        )

    def _resent(self) -> str:
        """Counts keys that differ from the target on the date of its newest version.

        Same rule as transforms._reject_changed_snapshot.
        """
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
      FROM {self.source}
      WHERE {self._parsed_date} = (SELECT last_valid_from FROM loadx_target)
      UNION ALL
      SELECT {self.keys}, CAST(NULL AS STRING), {self._row_hash()}
      FROM {self.target}
      WHERE {self.valid_from} <= (SELECT last_valid_from FROM loadx_target)
        AND ({self.is_active} OR {self.valid_until} > (SELECT last_valid_from FROM loadx_target))
    )
    GROUP BY {self.keys}
  )
)"""  # noqa: S608 -- all identifiers are quoted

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
                f"CASE WHEN {COL_ORIG_VALID_FROM} IS NULL "
                f"THEN current_timestamp() ELSE {COL_ORIG_INSERT_DATE} END"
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
)"""  # -- all identifiers are quoted
        if not self.config.enable_latest_record_flag:
            return f"{changes}\nSELECT * FROM loadx_changes"
        # A reappearing key takes the latest flag from its last closed version.
        latest = self.names.latest_record_flag
        previous = ", ".join(
            f"false AS {q(c)}" if c == latest else q(c) for c in output
        )
        same_key = " AND ".join(
            f"p.{q(c)} = c.{q(c)}" for c in self.config.business_keys
        )
        return f"""{changes}
SELECT * FROM loadx_changes
UNION ALL
SELECT {previous}, 'U'
FROM {self.target} AS p
LEFT SEMI JOIN (SELECT * FROM loadx_changes WHERE {UPSERT_FLAG_COLUMN} = 'I') AS c
  ON {same_key}
WHERE {q(latest)} AND NOT ({self.is_active})"""  # noqa: S608 -- all identifiers are quoted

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
            f",\n    row_number() OVER (PARTITION BY {self.keys} "
            f"ORDER BY {self.date} DESC) AS {COL_ROW_NUM}"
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
  FROM {self.target} AS t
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
  VALUES ({", ".join(f"s.{q(c)}" for c in output)})"""  # -- all identifiers are quoted
