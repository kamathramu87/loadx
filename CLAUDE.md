# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## Commands

```bash
# Install dependencies
make install          # uv sync

# Run tests with coverage
make test             # pytest in up to 4 parallel processes, with XML coverage output

# Run the tests on PySpark 4 (the default is 3.5)
make test-spark4

# Run the generated SQL tests on a local Spark Connect server, as Databricks serverless uses
make test-connect

# Run a single test file
uv run pytest tests/test_scd2_loader.py -v

# Run a single test
uv run pytest tests/test_scd2_loader.py::TestSCD2Load::test_initial_load -v

# All quality checks (uv lock, pre-commit, mypy, deptry)
make check

# Check the locked dependencies for known vulnerabilities
make audit

# Build package
make build

# Validate distributions without uploading
make build-check

# Serve documentation locally
make docs

# Build documentation strictly (fails on warnings)
make docs-test
```

## Architecture

This is a **PySpark library** for loading dimension tables. `SCD1Loader.load()` upserts without history (the newest row per key when `date_column` is set) and `OverwriteLoader.load()` replaces a table or a slice of it. `AppendLoader.load()` only adds rows, so repeating a load repeats its rows. `CDCLoader.load_scd1()` and `load_scd2()` apply insert, update and delete records from a change feed. All of these only write to Delta tables. The rest of this file covers the main strategy, Slowly Changing Dimension Type 2 (SCD2), which tracks historical changes to dimensional data using valid_from/valid_until date ranges, hash-based change detection, and active/delete flags.

SCD2 has two public entry points on `SCD2Loader`:

- `transform()` is a transformation only. With `df_tgt` it returns merge operations (`upsert_flag` `I`/`U`), not the full target table.
- `load()` runs the same pipeline and persists to a Delta table, then returns a `LoadSummary`. It needs a Delta-enabled Spark session.

### Module Layout

```
loadx/
├── __init__.py              # public exports
├── plan.py                  # LoadPlan: a checked load that preview() shows and load() writes
├── summary.py               # LoadSummary, returned by every load()
├── declarative.py           # `loadx.table` decorator: maps write_strategy to a loader method
├── sql_files.py             # run_sql_files(): joins SQL files that read each other into one query
├── exceptions.py            # Custom exception hierarchy
├── scd2/                    # SCD2 (history) strategy
│   ├── __init__.py          # exports SCD2Loader
│   ├── loader.py            # Public API: SCD2Loader + pipeline orchestration
│   ├── config.py            # SCD2Config, SCD2ColumnNames dataclasses
│   ├── delta.py             # Delta MERGE persistence, used by load()
│   ├── sql.py               # Generates the same load as a Spark SQL script
│   └── transforms.py        # All pure functions: validation, hashing, data transforms
├── scd1/                    # SCD1 (upsert) strategy
│   ├── loader.py            # Public API: SCD1Loader
│   ├── delta.py             # Delta MERGE that updates changed rows and inserts new keys
│   └── transforms.py        # Source and target validation
├── overwrite/               # Overwrite strategy
│   └── loader.py            # Public API: OverwriteLoader (whole table or replace_where)
├── append/                  # Append strategy
│   └── loader.py            # Public API: AppendLoader
├── cdc/                     # Change feed strategy
│   ├── loader.py            # Public API: CDCLoader.load_scd1() and load_scd2()
│   ├── config.py            # CDCOperations (operation codes), CDCFeed (column roles)
│   ├── delta.py             # Delta MERGE that updates, inserts and deletes current rows
│   └── transforms.py        # Record validation, ordering, comparison with target history
└── utils/
    ├── delta.py             # Identifier quoting, column checks and new columns, shared by strategies
    ├── writes.py            # Delta writes that report row counts, shared by strategies
    ├── types.py             # Converts source columns to the table's types, matching struct fields by name
    ├── sql.py               # Checks and script parts shared by the generated SQL
    ├── pipeline.py          # Records the steps of a table's function and joins them into one query
    ├── plan_sql.py          # Converts a Catalyst plan to SQL (classic Spark)
    ├── connect_sql.py       # Converts a Spark Connect plan to SQL
    ├── connect_expressions.py # Converts the expressions of a Spark Connect plan
    ├── spark_factory.py     # SparkSession factory
    └── logging_config.py    # Centralized logging
```

Outside the package, `databricks.yml`, `resources/`, `notebooks/` and `scripts/build_bundle_wheel.py` define a Databricks bundle job that tests the built wheel against real Delta tables. `examples/` has one self-contained Databricks notebook per scenario, listed in `docs/examples.md` and `examples/run_all.py`. `tests/test_examples.py` runs them all locally with stand-ins for `dbutils` and `display`. `.github/workflows/examples.yml` copies the folder to the Free Edition workspace after merges that change it, and runs them all there.

### Data Flow

```
SCD2Loader.transform()
  → SCD2Config.create()               # Build config from parameters
  → SCD2Loader._process()
      → transforms.validate_config()          # Keys, source_type, output column name collisions
      → transforms.validate_required_columns() # Business keys and date column exist
      → transforms.validate_source_columns()  # Reserved names, ignore/non_copy columns exist
      → transforms.validate_source_rows()     # Empty source, bad dates, null keys, conflicting rows per key + date
      → transforms.fixed_snapshot_date()      # Cast date column to TimestampType; one snapshot becomes a literal
      → transforms.prepare_source_data()      # Add placeholder SCD2 columns
      → transforms.validate_target()          # Target columns, one active row per key (if target)
      → types.fit_to_table()                   # Convert source columns to the target's types (if target)
      → transforms.handle_incremental_load()  # Reject a changed re-sent snapshot, merge active target rows (if target)
      → transforms.process_deletions()        # Handle records deleted between snapshots
      → transforms.validate_deletions()       # Only with max_delete_fraction
      → transforms.build_changes()
          → transforms.apply_hash_columns()       # SHA-256 hashes for change detection
          → transforms.filter_for_changes()       # Window-based lag comparison
          → transforms.add_support_columns()      # valid_from, valid_until, active_flag
          → transforms.finalize_output()          # Keep new/changed rows, select final columns
          → transforms.clear_previous_latest_flags()  # Reappearing keys (if target and latest flag enabled)

SCD2Loader.load(), and preview() up to the write
  → SCD2Loader._plan()
  → SCD2Loader._process()             # Same pipeline, reading the existing table as target
  → delta.persist_changes()
      → create the Delta table        # If missing; upsert_flag is dropped
      → delta.merge_changes()         # Otherwise MERGE on business keys + valid_from
  → delta.record_last_snapshot()      # Table property used to reject late snapshots
```

### Key Design Decisions

- **Change detection**: Two hash columns — `row_hash` (content only) and `row_hash_changed` (includes delete flag). A record is considered changed when `row_hash_changed` differs from the previous snapshot via a window `lag()`. Hashes are SHA-256 over JSON of the sorted columns with explicit nulls, excluding business keys and `ignore_columns`; changing this format changes stored hash values.
- **Deletion handling**: Deletions are detected by comparing source business keys between consecutive snapshots. Deleted records get a `delete_flag=True` and a closed `valid_until` date.
- **Source reads**: The source may be an expensive query, so each action or self-join on it costs a full read. `validate_source_rows()` collects everything it can in one narrow pass (`SourceSummary`), including the snapshot dates for `process_deletions()` unless they are too many or the current time, and whole rows are only shuffled once. Do not use `cache()`, which Databricks serverless rejects.
- **Incremental loads**: When a `df_tgt` is passed, only its active records (`valid_until == open_end_date`) are merged with source data; closed history rows are excluded because they would tie on the target date in the date-ordered windows. Only changed records (by hash) flow through the pipeline.
- **SCD2 column names are configurable** via `SCD2ColumnNames` dataclass — all output column names can be overridden.
- **`ignore_columns`**: List of column names excluded from hash calculations (e.g., audit timestamps that shouldn't trigger SCD2 changes).
- **`OPEN_END_DATE`** = `9999-12-31` marks currently active records. `open_end_date=None` is also supported, so comparisons against it must be null-safe. Use `transforms.open_end_timestamp()` rather than `f.lit(open_end_date)`, which depends on the Python process time zone.
- **Validity columns**: `validity_type` (`timestamp`/`date`) and `validity_end` (`exclusive`/`inclusive`) only change what is stored. The pipeline always works on timestamps where a version ends exactly when the next starts: `transforms.read_validity()` converts the target on the way in and `write_validity()` converts the changes on the way out. Source dates finer than a day or second are rejected so that this conversion is exact. `validate_target()` finds a changed `validity_end` from the versions themselves, so tables need no marker.
- **`source_type`**: `full` detects deletions between snapshots; `incremental` skips that and omits `delete_flag` from the output.
- **New columns**: `add_new_columns=True` adds missing top-level source columns with `ALTER TABLE`, after all validation has run against the target plus empty columns (`utils/delta.with_empty_columns`). Columns are never dropped or retyped.
- **Delta loads**: The latest snapshot date is stored in the table property `loadx.last_snapshot_micros`, because a load without changes leaves no other trace of its date. Writers to one dimension must be serialized because the transformation reads the target before the atomic merge.
- **Full history**: `load(full_history=True)` runs the pipeline against an empty copy of the target, so hashes use its column types, and overwrites the table instead of merging. `transforms.validate_replacement()` rejects a source that would lose the start or end of the stored history. Several active rows per key are allowed in the target, because a rebuild repairs them.
- **Change feeds**: `CDCLoader.load_scd2()` marks delete records with `COL_DELETED` and reuses `transforms.build_changes()`, so its tables match full-snapshot loads. Each change is compared with the history of its own key, not a table-wide date, because keys may arrive out of order. `load_scd1()` stores the sequence columns for that comparison and keeps nothing for deleted keys.
- **Previews**: `load()` and `preview()` of a loader take the same arguments and share `_plan()`, which runs every check and writes nothing. A new check belongs there, and a new write condition needs the same change in the `preview_*` function next to the MERGE. Previews join DataFrames instead of using temporary views, which Spark Connect resolves only when the result is read. Appends and overwrites use `types.fit_for_write()` before writing, because Delta 3 rejects other types and Delta 4 may cut values off.
- **Load summaries**: A MERGE returns its counts. Appends and overwrites are found in the table history by a `userMetadata` tag, and a new table by version 0, because Delta drops the tag there. Reading counts must never fail a load whose rows are written, so unknown counts are `None`. Do not set the tag in the session configuration, which other writers share.
- **`loadx.table`**: A thin layer over the loaders. Valid options come from the loader method's signature, so a new loader parameter needs no change in `declarative.py`.
- **Generated SQL**: each strategy's `sql.py` restates its load in SQL, so a change to a loader's semantics needs the same change there. `tests/test_scd2_sql.py` and `tests/test_generate_sql.py` compare the tables with `load()`. A failed check must also raise when there are no rows to write, or an empty source would clear an overwritten table (`utils/sql.checked_rows`).
- **Pipelines as SQL**: `Table.generate_sql()` runs the function while `utils/pipeline.py` records its `spark.sql()`, `transform()` and temporary view calls. The DataFrame operations in between are converted by `utils/plan_sql.py` on classic Spark, from the analysed Catalyst plan through py4j, and by `utils/connect_sql.py` and `connect_expressions.py` on Spark Connect, from the protobuf messages of its unresolved plan. Catalyst's SQL text leaves details out, so each expression is parsed again and must equal the original. An operation without a method raises an error. `tests/test_pipeline_sql.py` runs on both (`make test-connect`), so add a new operation to both or say in the test which one rejects it.
- **SQL files**: `run_sql_files()` names a step after its file, or after its `CREATE TEMP VIEW`, and never creates a view. Session views would clash between tables, Spark rejects parameters in them, and `generate_sql()` rejects commands. Each file becomes a CTE of one query instead, so a file must hold exactly one query and is checked before it is joined.
- **PySpark 3.5 and 4 are both supported**: the dependency groups `spark3` (default) and `spark4` hold matching Delta versions, and CI runs the tests on both.
- **Python 3.11 is the minimum** and CI tests it alongside 3.13, so avoid syntax and stdlib features added after 3.11.

### Documentation

The site is MkDocs Material: `docs/load/` has a page per strategy, `docs/guides/` one per task, `docs/reference/` the lookup pages and `docs/api/` the generated reference. Keep pages short: say what it does, show a small example, then the rules. Section links from the former single page are redirected by `docs/javascripts/old-links.js`, so update it when a page or heading it names moves. README links to the site instead of repeating it.

### Testing

Tests use `chispa` for PySpark DataFrame assertions. Session-scoped `spark` fixture in `conftest.py` is reused across all tests (local[1], test-optimized). `data_day1/day2/day3` fixtures simulate multi-day employee snapshots for integration tests.

`tests/test_delta_integration.py` runs `load()` against real local Delta tables; the first run downloads the Delta jars from Maven Central. `tests/test_delta_load.py` covers `delta.py` with mocks. Databricks-specific behaviour is covered by the bundle job: `databricks bundle deploy -t dev`, then `databricks bundle run -t dev scd2_integration`. The workflow `.github/workflows/databricks.yml` runs the same job on a Databricks Free Edition workspace (target `free`) after merges to `main` that change the library, notebook or bundle.
