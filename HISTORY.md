Changelog
=========

0.8.0 (2027-01-01)
------------------

- Add `full_history=True` to `SCD2Loader.load()`, `preview()` and `@loadx.table`. It builds the
  whole table again from a source with every snapshot, in one atomic write, so older history,
  late snapshots and corrections can be added to an existing table. A source that starts after
  the table's first version or ends before its last load is rejected.

0.7.0 (2026-12-30)
------------------

- Add `run_sql_files()`, which runs a list of SQL files where each one can read the ones before
  it by name. Files that create temporary views work as they are. It returns the rows of the last
  file, for example to a function under `@loadx.table`. The files can use parameters such as
  `:run_date`, and no view is created.

0.6.0 (2026-12-30)
------------------

- Add `generate_sql()` to tables declared with `@loadx.table`. It returns the function's steps
  and the load as one Spark SQL script, for every `write_strategy`. SQL steps keep their text, and
  PySpark steps are converted. It works on classic Spark and on Spark Connect.
- `SCD2Sql` has a `write` attribute, the same statement as `merge`.
- `generate_scd2_sql()` creates a new table with its columns in the same order as `load()`, also
  when the source has columns after its date.

0.5.0 (2026-12-30)
------------------

- **Breaking:** `load()`, `CDCLoader.load_scd1()` and `load_scd2()` return a `LoadSummary`
  instead of a DataFrame, also with `@loadx.table`. It has the number of rows inserted, updated
  and deleted, the duration, and the complete table as `summary.table`. To upgrade, replace
  `loader.load(...).show()` with `loader.load(...).table.show()`.
- Add `preview()` to every loader and to `@loadx.table`, and `preview_scd1()` and
  `preview_scd2()` to `CDCLoader`. It returns the rows that a load would insert, update or
  delete, and writes nothing.
- Fix `AppendLoader` and `OverwriteLoader` when a column's type differs from the table's. On
  Spark 4, an append could store 2.7 as 2 in an integer column without an error. Like the
  other loaders, they now convert values to the table's types and reject a value that does
  not fit. On Spark 3.5, where every other type was rejected, values that fit now load.
- `CDCLoader.load_scd1()` checks changes against stored rows with the same sequence before it
  adds new columns, so a rejected load leaves the table as it was.

0.4.0 (2026-12-30)
------------------

- **Check before upgrading:** loads now stop with an error in some cases that used to
  finish and store wrong or incomplete data. The main ones are values that do not fit the
  table's column types, a time of day for a date column, and an SCD2 snapshot sent again
  with different rows for a date that already started versions. See
  [common problems](https://kamathramu87.github.io/loadx/reference/common-problems/) for
  the fixes. Generate SQL scripts again to get the new checks.

- Fix SCD2 loads that swapped the values of struct fields in existing versions when the
  source had the fields in another order. All loaders that compare rows now match them by
  name.
- Fix SCD2 loads that cut off values and added a version in every load when a column's type
  differed from the table's, such as 10.7 for an integer column. Source values are now
  converted to the table's types first, and a value that does not fit is rejected in SCD1,
  SCD2 and change feed loads.
- Reject an SCD2 snapshot that differs from the table for the date of its newest versions.
  Such corrections were skipped without an error. Sending the same rows again still works.
- Fix `SCD1Loader` and `CDCLoader` dropping a source column named `_loadx_rank`, and reject
  the other names that change feeds and generated SQL use internally.
- Add `max_delete_fraction` to `SCD2Loader`, which stops a load if too many keys are missing
  from a snapshot.
- Ship type hints (`py.typed`), and correct the steps for replaying older snapshots.
- Add `validity_type` and `validity_end` to `SCD2Loader`, `CDCLoader.load_scd2()` and
  `generate_scd2_sql()`. `valid_from` and `valid_until` can be dates instead of timestamps,
  and a version can end one day or one second before the next one starts. The defaults keep
  the current behaviour.
- Fix SCD2 loads whose snapshot date is `current_timestamp()`. Spark calculated a new time
  after the checks, so with full snapshots an unchanged row could be marked as deleted and
  added again.

0.3.0 (2026-12-29)
------------------

- Add `AppendLoader`, which adds rows to a Delta table and keeps the existing ones.
- Add the `@loadx.table` decorator, which declares a table's name, primary key and write
  strategy (`scd1`, `scd2`, `overwrite`, `append`, `cdc_scd1` or `cdc_scd2`) on the function
  that returns its rows. The loader classes are unchanged.

0.2.0 (2026-12-29)
------------------

- **Breaking:** Rename `SCD2Loader.slowly_changing_dimension()` to
  `SCD2Loader.transform()` and remove the old name. The parameters and output are the
  same, so only the method name needs changing in existing code.
- Add `SCD1Loader`, which upserts rows into a Delta table and keeps no history.
  Set `date_column` to load several snapshots in one call.
- Add `OverwriteLoader`, which replaces a whole Delta table or only the rows matching a
  `replace_where` condition.
- Add `CDCLoader`, which applies insert, update and delete records from a change feed to
  a Delta table, with `load_scd1()` for current rows or `load_scd2()` for full history.
- Add `SCD2Loader.load()` to transform a snapshot and merge it into a Delta table.
- Add `add_new_columns` to every loader. When set, a load adds new source columns to an
  existing Delta table instead of raising an error.
- Add `generate_scd2_sql()`, which writes the SCD2 load as a Spark SQL script that can
  run without Python, for example in a SQL warehouse, and a read-only query that
  previews its changes.
- Document loading many past snapshots in one call.
- Make SCD2 loads faster by reading the source fewer times and moving less data between
  tasks. In a local test with 2 million rows, loads took about 40% less time.
- Reject late snapshots that previously created overlapping versions. Closed
  `valid_until` dates now count towards freshness, and `load()` records the latest
  snapshot date in the table property `loadx.last_snapshot_micros`, which needs
  permission to alter the table. `OldDataExceptionError` now reports both dates.
- Interpret a naive `open_end_date` in the Spark session time zone instead of the
  Python process time zone, so running from another machine no longer inserts
  unchanged rows again. Targets whose active rows do not match `open_end_date` are
  rejected. If this affects an existing table, pass the stored end date as a
  time-zone-aware `open_end_date`.
- Keep the original `insert_date` when a load closes or updates an existing version.
  Dates that earlier loads replaced cannot be restored. Generate SQL scripts again to
  get this fix.
- Raise `ConfigurationError` for unknown keys in an `scd_columns` dict, which were
  ignored before.
- Support SCD2 column names that contain dots or backticks.
- Reject map columns in SCD2 sources with a clear error that suggests a fix.
- Ignore case when checking for reserved and duplicate SCD2 column names, as Spark does
  by default. A source column such as `Valid_From` or `Deleted` is now rejected.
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
- Support PySpark 4, tested on 4.3, as well as 3.5. A new environment now gets PySpark 4
  unless you limit it, for example with `pip install loadx "pyspark<4"`. On Databricks,
  install with `%pip install --no-deps loadx` to keep the Spark that Databricks provides.
- Require Python 3.11 or later. Python 3.9 and 3.10 are no longer supported.
- Run CI checks for every pull request and main-branch push, with tests in parallel.
- Use the same Black version locally and in pre-commit. Remove unused overlapping tools.
