Changelog
=========

Unreleased
----------

- Add `SCD1Loader`, which upserts rows into a Delta table and keeps no history.
- Add `OverwriteLoader`, which replaces a whole Delta table or only the rows matching a
  `replace_where` condition.
- Add `SCD2Loader.load()` to transform a snapshot and merge it into a Delta table.
- Prototype: `generate_scd2_sql()` writes the SCD2 load as a Spark SQL script that can
  run without Python, for example in a SQL warehouse, and a read-only query that
  previews its changes.
- Document loading many past snapshots in one call.
- Reject late snapshots that previously created overlapping versions. Closed
  `valid_until` dates now count towards freshness, and `load()` records the latest
  snapshot date in the table property `loadx.last_snapshot_micros`, which needs
  permission to alter the table. `OldDataExceptionError` now reports both dates.
- Interpret a naive `open_end_date` in the Spark session time zone instead of the
  Python process time zone, so running from another machine no longer inserts
  unchanged rows again. Targets whose active rows do not match `open_end_date` are
  rejected. If this affects an existing table, pass the stored end date as a
  time-zone-aware `open_end_date`.
- Normalize snapshot dates to `TimestampType` before validation and processing.
  Support dates, timestamps, timestamp_ntz values and parseable strings; reject
  malformed strings in either ANSI mode and reject unsupported types. Document
  session-time-zone handling and validate duplicates after normalization.

- Preserve field boundaries and null positions in change hashes. Hash values
  change; see the documentation's hash compatibility guidance.
- Reject output names that overwrite internal processing columns and preserve
  source attributes when SCD2 output columns are renamed.
- Support business keys that share names with validation aggregation aliases.
- Clear the previous latest flag when a deleted key reappears, preserving its
  historical attributes and dates. This mode requires the full target history
  and its SCD2 output columns.
- Require Python 3.11 or later. Python 3.9 and 3.10 are no longer supported.
- Run CI checks for every pull request and main-branch push.
- Align development and published dependencies on PySpark 3.5.x, and use the
  same Black version locally and in pre-commit. Remove unused overlapping tools.
