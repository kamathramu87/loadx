# loadx

A PySpark library for loading dimension and lookup tables:

- **SCD2** (`SCD2Loader`) keeps the full history of every change.
- **SCD1** (`SCD1Loader`) updates rows in place and keeps no history.
- **Overwrite** (`OverwriteLoader`) replaces a whole table or part of it.
- **Change feed** (`CDCLoader`) applies insert, update and delete records, with or without history.

You can also [declare the table on a function](#declare-a-table) with `@loadx.table`, giving its primary key and write strategy.

SCD2 history uses valid_from/valid_until date ranges, SHA-256 hash-based change detection, and active/delete flags.

## Installation

Use the command for your tool:

```bash
# pip
pip install loadx

# uv, in a project
uv add loadx

# uv, in an existing virtual environment
uv pip install loadx

# Poetry
poetry add loadx
```

If Poetry reports that loadx is forbidden, limit your project's Python version to below 4,
for example `requires-python = ">=3.11,<4"`.

In a Databricks notebook, run this in its own cell. Databricks provides Spark, and
`--no-deps` keeps pip from installing another version over it:

```python
%pip install --no-deps loadx
```

loadx works with PySpark 3.5 (from 3.5.6) and 4. Outside Databricks, use the delta-spark
release that matches your PySpark version. PySpark 4 needs Java 17 or later.

Python 3.11 or later is required. If you are upgrading from 0.1.1, read the
[changelog](https://github.com/kamathramu87/loadx/blob/main/HISTORY.md) first:
`slowly_changing_dimension()` is now `transform()`, and change hashes are calculated
differently.

## Quick start

The example below is self-contained. It runs an initial load, then an incremental load against the result.

```python
from datetime import datetime

from pyspark.sql import SparkSession

from loadx import SCD2Loader

spark = SparkSession.builder.master("local[1]").getOrCreate()
loader = SCD2Loader(spark_session=spark)

columns = ["employee_id", "name", "department", "snapshot_date"]

# Day 1: initial full snapshot
day1 = spark.createDataFrame(
    [
        (1, "Alice", "Engineering", datetime(2024, 1, 1)),
        (2, "Bob", "Sales", datetime(2024, 1, 1)),
    ],
    columns,
)

target = loader.transform(
    df_src=day1,
    business_keys=["employee_id"],
    date_column="snapshot_date",
)
target.show()

# Day 2: Alice moves to Marketing, Bob is unchanged, Carol is new
day2 = spark.createDataFrame(
    [
        (1, "Alice", "Marketing", datetime(2024, 1, 2)),
        (2, "Bob", "Sales", datetime(2024, 1, 2)),
        (3, "Carol", "Finance", datetime(2024, 1, 2)),
    ],
    columns,
)

changes = loader.transform(
    df_src=day2,
    business_keys=["employee_id"],
    date_column="snapshot_date",
    df_tgt=target,
)
changes.show()
```

The first call has no target, so every row is an insert (`upsert_flag = "I"`) and the result is the complete initial table.

**With `df_tgt`, the output is a set of merge operations, not the complete target table.** It contains only the rows that need to change in the target:

| employee_id | department | valid_from | valid_until | active_flag | upsert_flag |
|---|---|---|---|---|---|
| 1 | Engineering | 2024-01-01 | 2024-01-02 | `False` | `U` — close the existing version |
| 1 | Marketing | 2024-01-02 | 9999-12-31 | `True` | `I` — insert the new version |
| 3 | Finance | 2024-01-02 | 9999-12-31 | `True` | `I` — insert the new key |

Bob is unchanged, so he does not appear. Do not overwrite the target with this output.

## Load directly into Delta (Databricks)

`load()` handles transformation and persistence together. It creates a missing
Delta table and merges subsequent batches on the business keys plus `valid_from`.

```python
loader.load(day1, "catalog.schema.dim_employee", "employee_id")
history = loader.load(day2, "catalog.schema.dim_employee", "employee_id")
```

It returns the complete persisted table. Matched `U` operations update existing
versions; unmatched `I` operations insert versions. Unchanged rows and closed
history are retained. New tables omit the internal `upsert_flag` column.
All transformation options, including custom SCD column names, nullable open-end
dates, `enable_latest_record_flag`, and `source_type`, are supported.

Use a Delta-enabled Spark session and an existing schema with create/write
permissions. Pass an unquoted table, schema.table, or catalog.schema.table name.
Existing targets must have compatible business and SCD2 columns; their
`snapshot_date` column is optional. Pass `add_new_columns=True` to add new source columns to an
existing table; see [new source columns](https://kamathramu87.github.io/loadx/#new-source-columns). Serialize
writers for each dimension because transformation reads precede the atomic merge.
`load()` records the latest snapshot date in the table property
`loadx.last_snapshot_micros`, so any batch older than the last load raises
`OldDataExceptionError`, even if that load changed nothing. This needs permission to
alter the table. Re-sending the latest snapshot is safe. Empty sources retain the transformer's validation error.
The merge follows [Databricks MERGE semantics](https://docs.databricks.com/aws/en/delta/merge).

### Declare a table

`@loadx.table` keeps a table's name, primary key and write strategy next to the function
that returns its rows:

```python
import loadx


@loadx.table(
    name="catalog.schema.dim_employee",
    primary_key="employee_id",
    write_strategy="scd2",
)
def dim_employee():
    return spark.table("staging.employee")


dim_employee.load()
```

Nothing is written until you call `load()`, which returns the complete table. The
strategies are `scd1`, `scd2`, `overwrite`, `cdc_scd1` and `cdc_scd2`. See
[declare a table](https://kamathramu87.github.io/loadx/#declare-a-table) for their options.

### Load past snapshots in one call

To build a dimension from existing history, pass all past snapshots in one DataFrame.
`load()` works through them in date order and gives the same versions as loading
them one at a time:

```python
past = day1.unionByName(day2)
history = loader.load(past, "catalog.schema.dim_employee_history", "employee_id")
```

Load the oldest history first, because snapshots older than the last load are not
added later. See [history load](https://kamathramu87.github.io/loadx/#history-load) for the rules.

### Generate SQL

`generate_scd2_sql()` returns the load as a Spark SQL script instead of running it. SQL
users can read it and run it without Python, for example in a Databricks SQL warehouse.

```python
from loadx import generate_scd2_sql

script = generate_scd2_sql(
    source_table="staging.employee",
    target_table="gold.dim_employee",
    columns=spark.table("staging.employee").columns,
    business_keys="employee_id",
)
print(script)  # the load, to copy into a SQL editor or save as a .sql file
print(script.preview)  # a read-only query showing what the load would change
```

The same script does the first load and every later one. The preview needs an existing
target table. See [Generate SQL](https://kamathramu87.github.io/loadx/#generate-sql) for the limits.

### Databricks bundle integration job

The Databricks Asset Bundle in `databricks.yml` builds this checkout into a wheel and
deploys the `loadx-integration` job (bundle key `scd2_integration`). Its serverless
notebook installs that wheel with `--no-deps` (Databricks supplies Spark), restarts
Python, and tests every loader against real Delta tables: SCD2, SCD1, overwrite,
generated SQL and CDC. It does not invoke pytest or import the source checkout. All
scenarios run even if one fails, and any failure then fails the job.

The notebook header selects serverless environment version 5, because version 1 has
Python 3.10 and loadx needs 3.11.

With a current Databricks CLI, `uv`, and workspace authentication configured:

```bash
databricks bundle validate -t dev
databricks bundle deploy -t dev
databricks bundle run -t dev scd2_integration
```

The `dev` target uses the Azure workspace configured in `databricks.yml` and
`lakehouse_dev.bronze`. Override the scratch schema at deployment:

```bash
databricks bundle deploy -t dev --var test_schema=catalog.scratch_schema
databricks bundle run -t dev scd2_integration
```

To also test the generated SQL in a SQL warehouse, add `--var sql_warehouse=<warehouse ID>`
when deploying. The `dev` target skips those scenarios by default.

The `free` target runs the same job on a Databricks Free Edition workspace, from the
`Databricks integration` GitHub workflow. See
[CONTRIBUTING.md](https://github.com/kamathramu87/loadx/blob/main/CONTRIBUTING.md#running-the-integration-tests-on-databricks-free-edition)
for the setup.

Deployment builds a fresh wheel in `dist/bundle/` and synchronizes it with the
notebook. Library dependencies are intentionally not reinstalled in Databricks,
and source files in `loadx/` are excluded from workspace sync to ensure the tests
exercise the installed package. The notebook's `wheel_dir`, `test_schema`
and `sql_warehouse` parameters are populated by the bundle job.

Each scenario creates uniquely named `loadx_test_<uuid>` tables and drops only those
tables in cleanup. The checks cover:

- SCD2: creation, version updates, composite keys, replay, deletion and reappearance,
  incremental feeds, custom metadata, null open-end dates and pre-created targets.
- SCD1: updates, inserts, null values, replay, keys absent from the source, and several
  snapshots in one load.
- Overwrite: the whole table and a `replace_where` slice.
- Generated SQL: the same rows as `load()` after each of four snapshots, and the preview.
  The script runs on the job's serverless compute and, if `sql_warehouse` is set, in a
  SQL warehouse too.
- CDC: with and without history, late and repeated changes, custom operation codes, and
  records read from a real Delta change data feed.
- Invalid input, which must leave the table unchanged.

The notebook displays a results table. An interrupted job may leave
some of its test tables for manual cleanup.

The test schema must already exist and its backing storage must permit table
creation and writes. The job does not create schemas or change storage permissions.


To exclude columns such as audit timestamps from change detection, pass `ignore_columns=["updated_at"]`.

Snapshot dates can be Spark dates, timestamps, timestamps without a time zone, or
strings parseable as timestamps. They are normalized to `TimestampType` before
validation and ordering. Dates and values without an explicit offset use the
Spark session time zone; malformed strings and unsupported types raise
`DataValidationError`. See [input validation](https://kamathramu87.github.io/loadx/#input-validation).

With `enable_latest_record_flag=True`, pass the full target history with all SCD2
columns. A reappearing key emits an update clearing the previous closed version's
latest flag as well as an insert for the new version.

Hashes now use structured JSON with explicit nulls, excluding business keys and
ignored columns. This changes stored hash values from earlier releases; see
[hash compatibility](https://kamathramu87.github.io/loadx/#hash-compatibility) before comparing persisted
hashes outside the loader.

## SCD2 output columns

| Column | Description |
|--------|-------------|
| `valid_from` | Date the record became active |
| `valid_until` | Date the record was superseded (`9999-12-31` = currently active) |
| `active_flag` | `True` for the current version of a record |
| `delete_flag` | `True` for records deleted from the source (full snapshots only) |
| `row_hash` | SHA-256 hash of the non-key columns, used for change detection |
| `insert_date` | Timestamp when this record version was written |
| `latest_record_flag` | `True` for the most recent record per key (when `enable_latest_record_flag=True`) |
| `upsert_flag` | `I` (insert) or `U` (update) for downstream merge operations |

## Upsert without history (SCD1)

Use `SCD1Loader` when only the latest values matter, such as fixing a customer's phone
number. It keeps one row per business key in a Delta table.

```python
from loadx import SCD1Loader

scd1 = SCD1Loader(spark_session=spark)
customers = scd1.load(df_customers, "catalog.schema.dim_customer", "customer_id")
```

The first call creates the table. Later calls update rows whose values changed and
insert new keys. Keys missing from the source stay in the table, so the source can hold
all rows or only the changed ones. Rows are never deleted.

Without `date_column`, the source needs one row per key. Exact duplicates are collapsed,
and different rows for the same key raise `DataValidationError`. The table gets the
source columns only; no date, hash or flag columns are added.

### Load several snapshots in one call

Set `date_column` when the source holds more than one snapshot:

```python
scd1.load(
    df_all_snapshots,
    "catalog.schema.dim_customer",
    "customer_id",
    date_column="snapshot_date",
)
```

The newest row of each key is written to the table, including `snapshot_date`. A key
missing from the latest snapshot keeps its last known row. A row older than the stored
one is skipped, so loading snapshots together or one by one, in any order, gives the same
table. Loading the same date again replaces the row, so you can correct a snapshot.

## Replace a table or part of it (overwrite)

Use `OverwriteLoader` to replace all rows, for example in a small lookup table, or only
the rows matching a SQL condition, such as one date or partition.

```python
from loadx import OverwriteLoader

overwrite = OverwriteLoader(spark_session=spark)

# Replace the whole table
overwrite.load(df_countries, "catalog.schema.country")

# Replace one day and keep every other day
overwrite.load(
    df_orders,
    "catalog.schema.orders",
    replace_where="order_date = '2026-01-31'",
)
```

With `replace_where`, every source row must match the condition, so running the same
load again does not add rows. The table does not need to be partitioned. An empty source
raises `EmptyDataExceptionError` instead of clearing the table.

Both loaders need a Delta-enabled Spark session and an existing schema. An existing
table must have the same column names as the source, in any order. Set
`add_new_columns=True` to add new source columns to the table.

## Apply a change feed (CDC)

Use `CDCLoader` when the source is not a table of rows but a list of what happened to
them: one insert, update or delete record at a time, as written by tools such as
Debezium or AWS DMS, or by Delta change data feed.

```python
from loadx import CDCLoader

cdc = CDCLoader(spark_session=spark)

df_changes = spark.createDataFrame(
    [
        ("I", 1, "Alice", "Engineering", "2024-01-01 09:00:00", 101),
        ("I", 2, "Bob", "Sales", "2024-01-01 09:00:00", 102),
        ("U", 1, "Alice", "Marketing", "2024-01-02 14:30:00", 103),
        ("D", 2, None, None, "2024-01-03 08:15:00", 104),
    ],
    ["op", "employee_id", "name", "department", "changed_at", "log_position"],
)

# Current rows only: Alice in Marketing. Bob is removed.
cdc.load_scd1(
    df_changes,
    "catalog.schema.employee",
    business_keys="employee_id",
    sequence_columns=["changed_at", "log_position"],
)

# Every version: Alice has two, and Bob's is closed with delete_flag = true.
cdc.load_scd2(
    df_changes,
    "catalog.schema.dim_employee",
    business_keys="employee_id",
    sequence_columns=["changed_at", "log_position"],
)
```

`sequence_columns` orders the changes of each key, so a batch can hold many changes per
key in any row order. Add a second column, such as a log position, if two changes can
have the same time. For `load_scd2()`, the first column must be the time of the change
and becomes `valid_from`.

Repeating a batch changes nothing. Insert and update records must hold the complete new
row. See [change feeds](https://kamathramu87.github.io/loadx/#apply-a-change-feed-cdc) for operation codes, late
changes, streaming and continuing an existing table.

## Documentation

Full documentation at [kamathramu87.github.io/loadx](https://kamathramu87.github.io/loadx).
If a load fails, look up the error under
[common problems](https://kamathramu87.github.io/loadx/#common-problems).
