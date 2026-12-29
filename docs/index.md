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

## Quick Start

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

### Incremental Load

The first call has no target, so every row is an insert (`upsert_flag = "I"`) and the result is the complete initial table.

**With `df_tgt`, the output is a set of merge operations, not the complete target table.** It contains only the rows that need to change in the target:

| employee_id | department | valid_from | valid_until | active_flag | upsert_flag |
|---|---|---|---|---|---|
| 1 | Engineering | 2024-01-01 | 2024-01-02 | `False` | `U` — close the existing version |
| 1 | Marketing | 2024-01-02 | 9999-12-31 | `True` | `I` — insert the new version |
| 3 | Finance | 2024-01-02 | 9999-12-31 | `True` | `I` — insert the new key |

Bob is unchanged, so he does not appear. Do not overwrite the target with this output,
or unchanged records will be lost.

### Load directly into a Delta table

Use `load()` to transform and persist each batch together:

```python
loader.load(day1, "catalog.schema.dim_employee", "employee_id")
history = loader.load(day2, "catalog.schema.dim_employee", "employee_id")
```

The first call creates a missing Delta table. Subsequent calls match on business
keys plus `valid_from`, update matching `U` operations, and insert unmatched `I`
operations. Closed history and unchanged rows remain intact. New tables omit the
source-only `upsert_flag`; the returned DataFrame contains the full target history.

All transformation options are supported, including custom SCD column names,
`source_type`, and `enable_latest_record_flag`; see the
[parameter table](#scd2loaderload). Existing tables must have compatible
business and metadata columns; `snapshot_date` is optional. To add
new source columns to the table, see [new source columns](#new-source-columns). Use an existing schema and a Delta-enabled Spark session. Serialize
writers to the same dimension because transformation reads precede the atomic merge.
Empty batches follow the existing transformer's validation rules.

`load()` records the latest snapshot date in the table property
`loadx.last_snapshot_micros` (epoch microseconds), so a batch older than the last load
raises `OldDataExceptionError` even if that load changed nothing. Setting the property
needs permission to alter the table (`MODIFY` in Unity Catalog). Tables written by
earlier versions get the property on their next load. To replay older snapshots on
purpose, first remove the newer versions from the table, then run
`ALTER TABLE ... UNSET TBLPROPERTIES ('loadx.last_snapshot_micros')`.

The Databricks Asset Bundle in `databricks.yml` builds and deploys the library
wheel and a serverless notebook job. Deploy and run it with:

```bash
databricks bundle deploy -t dev
databricks bundle run -t dev scd2_integration
```

The notebook installs the built wheel, restarts Python, and tests SCD2, SCD1,
overwrite, generated SQL and CDC loads directly, without pytest. Every scenario runs,
a results table is displayed, and any failure fails the job. Override the existing
scratch schema with `--var test_schema=catalog.schema` when deploying. The configured
schema's backing storage must permit table creation and writes. Each scenario cleans up
its own uniquely named tables.

### Generate SQL

`generate_scd2_sql()` returns the load as Spark SQL instead of running it. Use it to give
SQL users a script they can read and run without Python, for example in a Databricks SQL
warehouse, or to check what a load would change before running it.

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

**The load** creates the table if it is missing, then checks the data and merges the
changes in one statement. The same script does the first load and every later one. The
resulting table matches `load()`, including `row_hash`.

**The preview** returns the rows the load would write, with `upsert_flag` `I` for a new
version and `U` for an existing version that it closes. No rows mean nothing would
change. The target table must exist.

Both fail with a message starting with `loadx:` if the source or target data is invalid,
such as null keys or an old snapshot. Limits:

- The column list is fixed, so generate the script again when the source columns change.
- A late snapshot is not rejected if the load before it changed nothing. `load()`
  detects this with a table property that the script does not use.
- Extra columns in an existing target are left null for new rows instead of being rejected.

### History load

To build a dimension from existing history, pass all past snapshots in one DataFrame.
There is no separate mode: the loader compares each snapshot with the previous one, in
`date_column` order, and creates a version for every change.

```python
past_snapshots = day1.unionByName(day2)  # or spark.read of your snapshot archive

history = loader.load(
    past_snapshots, "catalog.schema.dim_employee_history", "employee_id"
)
```

With the Quick Start data, the table holds the full history after one call:

| employee_id | department | valid_from | valid_until | active_flag |
|---|---|---|---|---|
| 1 | Engineering | 2024-01-01 | 2024-01-02 | `False` |
| 1 | Marketing | 2024-01-02 | 9999-12-31 | `True` |
| 2 | Sales | 2024-01-01 | 9999-12-31 | `True` |
| 3 | Finance | 2024-01-02 | 9999-12-31 | `True` |

These are the same versions as loading the snapshots one at a time, except that
`insert_date` is the time of the single load. Afterwards, keep loading new snapshots
into the same table as usual. `transform()` accepts several snapshots in the same way.

- **Keep the snapshot date on every row.** Each key can have one row per date. Exact
  duplicates are collapsed, and conflicting rows are rejected.
- **Use complete snapshots with `SourceType.FULL`.** A key missing from a snapshot is
  closed as deleted on that snapshot's date. For an archive of changed rows only, use
  `SourceType.INCREMENTAL`.
- **Load the oldest history first.** You can split a long history into several calls
  if each call holds later dates than the one before.
- **Older history cannot be added to a loaded table.** A batch that is entirely older
  than the last load raises `OldDataExceptionError`. If a batch also contains newer
  snapshots, its older ones are **skipped without an error**. To add earlier history,
  load everything into a new table.

#### Target contract

`df_tgt` is the SCD2 table built from earlier loads, after their output has been merged. You can pass the full table, including closed history.

| Rule | Detail |
|---|---|
| Required columns | The retained source attributes plus `valid_from` and `valid_until`; `snapshot_date` is optional in the target. With `enable_latest_record_flag=True`, pass the full history with all configured SCD2 output columns. |
| Eligible records | Current records, where `valid_until` equals `open_end_date` (or is null when `open_end_date=None`). A reappearing key also emits a `U` row clearing its previous closed version's latest flag, when enabled. Historical dates and attributes are preserved. |
| One current record per key | A target with more than one current record for a business key is rejected with `DataValidationError`. |
| Freshness | A source older than the latest target `valid_from` or closed `valid_until` raises `OldDataExceptionError`. Source rows dated on or before the latest `valid_from` are ignored. If the previous load changed nothing, the target holds no trace of its date, so only `load()` can detect a late snapshot after it. |
| Open end date | Use the same `open_end_date` for every load. If the target has rows with a true `active_flag` whose `valid_until` differs from it, the load raises `DataValidationError`. |
| Applying the output | Merge on business keys plus `valid_from`: update `U` rows, insert `I` rows. |

### Source Type

Use `SourceType.FULL` (default) when the source is a complete daily/periodic snapshot — records absent from the latest snapshot are detected as deletions and `delete_flag` is included in the output:

```python
from loadx import SCD2Loader, SourceType

result_df = loader.transform(
    df_src=source_df,
    business_keys=["employee_id"],
    date_column="snapshot_date",
    source_type=SourceType.FULL,  # default
)
```

Use `SourceType.INCREMENTAL` when the source only contains new or changed records — deletion detection is skipped and `delete_flag` is omitted from the output:

```python
result_df = loader.transform(
    df_src=source_df,
    business_keys=["employee_id"],
    date_column="snapshot_date",
    source_type=SourceType.INCREMENTAL,
)
```

### Latest Record Flag

Add a `latest_record_flag` column to identify the most recent record per business key across all historical versions:

```python
result_df = loader.transform(
    df_src=source_df,
    business_keys=["employee_id"],
    date_column="snapshot_date",
    enable_latest_record_flag=True,
)
```

Use this option consistently from the initial load onward. For incremental loads,
pass the complete target history, including its SCD2 metadata. When a deleted key
reappears, merge both the new insert and the update clearing the old latest flag.
That historical update preserves the existing dates, attributes, hash and insert timestamp.

### Hash compatibility

`row_hash` uses SHA-256 over JSON with sorted attribute names and explicit nulls.
Business keys, the snapshot date and `ignore_columns` are excluded. Field boundaries
are preserved, so delimiters inside values and null positions cannot hide changes.
Keep attribute names and types consistent between loads.

This format changes hash values produced by earlier delimiter-based releases.
The loader recomputes hashes from attributes on both sides of an incremental load,
so existing hashes do not cause artificial versions. Unchanged target rows retain
their stored hashes until rewritten. Consumers that compare stored hashes outside
the loader should backfill `row_hash` using the new format before comparing them.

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

Dates can be Spark dates, timestamps or strings that Spark can parse as timestamps, and
keep their type in the table. Null or invalid dates raise `DataValidationError`, as do
different rows for the same key and newest date.

To start using `date_column` with a table that has no such column, add the column to the
table first. Rows with a null date count as older than any snapshot.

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
table must have the same column names as the source, in any order, unless you
[add new source columns](#new-source-columns).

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

Repeating a batch changes nothing, and an empty batch is allowed. Run one load at a time
per table.

**What the records need**

- Insert and update records must hold the **complete new row**. Records with only the
  changed columns would write nulls into the others.
- Flat columns. For nested records such as Debezium's, select the key, the fields of
  `after` and the operation first, and take the key from `before` for deletes. Remove the
  empty message that Debezium sends to Kafka after each delete.
- The operation in `op`, or the column named by `operation_column`. `I`/`U`/`D`,
  `c`/`r`/`u`/`d`, `insert`/`update`/`delete` and Delta's `_change_type` values work
  as they are. Any other value raises `DataValidationError`. Describe other codes with
  `CDCOperations`, for example for SQL Server:

```python
from loadx import CDCOperations

# 1 delete, 2 insert, 3 row before the update, 4 row after the update
sql_server = CDCOperations(upsert=("2", "4"), delete=("1",), ignore=("3",))
```

**Late changes**

| | `load_scd1()` | `load_scd2()` |
|---|---|---|
| Older than what the table holds for that key | Skipped | Skipped, and not added to the history |
| Older than a delete from an earlier batch | **Adds the row again**, because nothing is kept for deleted keys. Load batches in order. | Skipped |
| Different change with the same sequence as the stored row | `DataValidationError` | `DataValidationError` if the time is the same. Load all changes of a key at one time in one batch. |

**Start from an existing table.** `load_scd2()` can continue a table created by
`SCD2Loader.load()` with full snapshots. Rename the time column to the table's snapshot
date column and pass it first in `sequence_columns`. Changes up to the last snapshot date
are skipped. `load_scd1()` needs the sequence columns in the table. If they are missing,
add them with `ALTER TABLE ... ADD COLUMNS`; rows without a value count as older than any
change.

**Streaming.** Call the loader in `foreachBatch`, with the session of the batch:

```python
def apply_changes(batch, batch_id):
    CDCLoader(batch.sparkSession).load_scd1(
        batch,
        "catalog.schema.employee",
        business_keys="employee_id",
        sequence_columns=["_commit_timestamp", "_commit_version"],
        operation_column="_change_type",
    )


(
    spark.readStream.option("readChangeFeed", "true")
    .table("catalog.schema.employee_source")
    .writeStream.foreachBatch(apply_changes)
    .option("checkpointLocation", "/Volumes/catalog/schema/checkpoints/employee")
    .trigger(availableNow=True)
    .start()
)
```

## Declare a table

`@loadx.table` keeps a table's name, primary key and write strategy next to the function
that returns its rows. It uses the loaders described above, so the results are the same.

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

Decorating the function writes nothing. `dim_employee.load()` runs it, writes the table and
returns the complete table. `dim_employee()` only returns the function's DataFrame, which
is useful in tests.

| `write_strategy` | What it does | Same as | Options you must set |
|---|---|---|---|
| `"scd1"` | Updates rows in place | `SCD1Loader.load()` | |
| `"scd2"` | Keeps every version | `SCD2Loader.load()` | |
| `"overwrite"` | Replaces the table, or part of it with `replace_where` | `OverwriteLoader.load()` | |
| `"cdc_scd1"` | Applies a change feed without history | `CDCLoader.load_scd1()` | `sequence_columns` |
| `"cdc_scd2"` | Applies a change feed with history | `CDCLoader.load_scd2()` | `sequence_columns` |

`primary_key` is one column or a list, and is called `business_keys` in the loaders.
`"overwrite"` does not use a key, so it rejects one.

Give any other option of the loader method in the same place, under the same name:

```python
@loadx.table(
    name="catalog.schema.dim_employee",
    primary_key="employee_id",
    write_strategy="scd2",
    date_column="snapshot_date",
    ignore_columns=["updated_at"],
    add_new_columns=True,
)
def dim_employee(day):
    return spark.table("staging.employee").where(f"snapshot_date = '{day}'")


dim_employee.load("2026-01-31")
```

Arguments of `load()` are passed to the function. A wrong strategy, an unknown option or a
missing key raises an error when the function is declared, before any data is read.

**If you know dlt from dltHub:** `primary_key` and the decorator work in a similar way, but
`write_strategy` is a single word instead of a `write_disposition`, the function must
`return` one DataFrame instead of using `yield`, and there is no pipeline to run. There is
no append strategy.

## New source columns

By default, a load stops with `DataValidationError` when the source has a column that the
table lacks. Pass `add_new_columns=True` to add such columns to the table instead:

```python
loader.load(day3, "catalog.schema.dim_employee", "employee_id", add_new_columns=True)
```

Every loader that writes a table has this option: `SCD2Loader.load()`,
`SCD1Loader.load()`, `OverwriteLoader.load()`, `CDCLoader.load_scd1()` and
`CDCLoader.load_scd2()`.

- **Existing rows get nulls** in the new columns.
- **With history (SCD2), each key that has a value in a new column gets a new version**,
  because its row changed. That can be every key. To avoid it, list the column in
  `ignore_columns`; it is then filled in only when another change starts a version.
- **Columns are only added.** A column missing from the source is still an error, and
  types never change. A name that differs from a table column only in upper or lower case
  is an error too.
- **Only new top-level columns are added**, not new fields inside an existing struct.
- The columns are added just before the data is written, after all checks have passed. If
  the write itself then fails, the empty columns stay, and loading again is safe.
- The load needs permission to alter the table (`MODIFY` in Unity Catalog).

The scripts from `generate_scd2_sql()` do not add columns. Run
`ALTER TABLE ... ADD COLUMNS` before using a script with a new column.

## API Reference

### `loadx.table(...)`

| Parameter | Type | Default | Description |
|---|---|---|---|
| `name` | `str` | — | Unquoted `table`, `schema.table` or `catalog.schema.table` |
| `write_strategy` | `WriteStrategy` or `str` | — | `"scd1"`, `"scd2"`, `"overwrite"`, `"cdc_scd1"` or `"cdc_scd2"` |
| `primary_key` | `list[str]` or `str` or `None` | `None` | Columns that uniquely identify a row. Required except for `"overwrite"` |
| other options | | | Any other parameter of the loader method that the strategy uses |

### `SCD2Loader(spark_session=None)`

| Parameter | Type | Description |
|---|---|---|
| `spark_session` | `SparkSession` or `None` | Existing SparkSession. Creates one if not provided. |

### `SCD2Loader.load(...)`

Takes the options of `transform()`, with a table name instead of `df_tgt`. Returns the complete table after the load.

| Parameter | Type | Default | Description |
|---|---|---|---|
| `df_src` | `DataFrame` | — | Source rows, from one or more snapshots |
| `target_table` | `str` | — | Unquoted `table`, `schema.table` or `catalog.schema.table`. Created if missing; its schema must exist |
| `business_keys` | `list[str]` or `str` | — | Columns that uniquely identify a dimension row |
| `date_column` | `str` | `snapshot_date` | Snapshot column of Spark type `date`, `timestamp`, `timestamp_ntz`, or parseable `string`; normalized to `timestamp` |
| `ignore_columns` | `list[str]` or `None` | `None` | Columns whose changes do not create a new version |
| `non_copy_fields` | `list[str]` or `None` | `None` | Source columns that are not written to the table |
| `open_end_date` | `datetime` or `None` | `9999-12-31` | `valid_until` value for active records. Use the same value for every load |
| `scd_columns` | `SCD2ColumnNames` or `dict[str, str]` or `None` | `None` | Override default SCD2 output column names. Use the same names for every load |
| `enable_latest_record_flag` | `bool` | `False` | Adds a `latest_record_flag` column marking the most recent record per business key. Set it from the first load |
| `source_type` | `SourceType` | `SourceType.FULL` | `FULL` for complete snapshots, where a missing key means it was deleted. `INCREMENTAL` for feeds with only new or changed records. Use the same value for every load |
| `add_new_columns` | `bool` | `False` | Add source columns that the table lacks. See [new source columns](#new-source-columns) |

### `SCD1Loader.load(...)`

| Parameter | Type | Default | Description |
|---|---|---|---|
| `df_src` | `DataFrame` | — | Source rows, one per business key |
| `target_table` | `str` | — | Unquoted `table`, `schema.table` or `catalog.schema.table` |
| `business_keys` | `list[str]` or `str` | — | Columns that uniquely identify a row |
| `add_new_columns` | `bool` | `False` | Add source columns that the table lacks. See [new source columns](#new-source-columns) |

### `OverwriteLoader.load(...)`

| Parameter | Type | Default | Description |
|---|---|---|---|
| `df_src` | `DataFrame` | — | Rows to write |
| `target_table` | `str` | — | Unquoted `table`, `schema.table` or `catalog.schema.table` |
| `replace_where` | `str` or `None` | `None` | SQL condition choosing the rows to replace. Replaces the whole table when omitted |
| `add_new_columns` | `bool` | `False` | Add source columns that the table lacks. See [new source columns](#new-source-columns) |

### `CDCLoader.load_scd1(...)` and `CDCLoader.load_scd2(...)`

| Parameter | Type | Default | Description |
|---|---|---|---|
| `df_changes` | `DataFrame` | — | Change records |
| `target_table` | `str` | — | Unquoted `table`, `schema.table` or `catalog.schema.table` |
| `business_keys` | `list[str]` or `str` | — | Columns that uniquely identify a row |
| `sequence_columns` | `list[str]` or `str` | — | Columns that order the changes of a key, most significant first. For `load_scd2()`, the first is the time of the change |
| `operation_column` | `str` | `"op"` | Column that says what each record does |
| `operations` | `CDCOperations` or `None` | `None` | Meaning of the operation values. The default covers common tools |
| `non_copy_fields` | `list[str]` or `None` | `None` | Source columns to leave out of the table |
| `add_new_columns` | `bool` | `False` | Add source columns that the table lacks. See [new source columns](#new-source-columns) |

`load_scd2()` also takes `ignore_columns`, `open_end_date`, `scd_columns` and
`enable_latest_record_flag`, which work as in `SCD2Loader.load()`.

### `SCD2Loader.transform(...)`

| Parameter | Type | Default | Description |
|---|---|---|---|
| `df_src` | `DataFrame` | — | Source snapshot DataFrame |
| `business_keys` | `list[str]` or `str` | — | Columns that uniquely identify a dimension row |
| `date_column` | `str` | `snapshot_date` | Snapshot column of Spark type `date`, `timestamp`, `timestamp_ntz`, or parseable `string`; normalized to `timestamp` |
| `df_tgt` | `DataFrame` or `None` | `None` | Existing SCD2 table for incremental loads. See [Target contract](#target-contract) |
| `ignore_columns` | `list[str]` or `None` | `None` | Columns excluded from hash-based change detection |
| `non_copy_fields` | `list[str]` or `None` | `None` | Source columns excluded from the output |
| `open_end_date` | `datetime` or `None` | `9999-12-31` | `valid_until` value for currently active records. Naive values use `spark.sql.session.timeZone`; time-zone-aware values are exact instants |
| `scd_columns` | `SCD2ColumnNames` or `dict[str, str]` or `None` | `None` | Override default SCD2 output column names |
| `enable_latest_record_flag` | `bool` | `False` | When `True`, adds a `latest_record_flag` column marking the most recent record per business key |
| `source_type` | `SourceType` | `SourceType.FULL` | `FULL` for complete snapshots (deletion detection enabled, `delete_flag` included). `INCREMENTAL` for feeds that only contain new/changed records (deletion detection skipped, `delete_flag` omitted) |

## Output Columns

The resulting DataFrame includes all source columns plus:

| Column | Default Name | Description |
|---|---|---|
| `valid_from` | `valid_from` | Date when the record became active |
| `valid_until` | `valid_until` | Date when the record was superseded (`9999-12-31` if still active) |
| `active_flag` | `active_flag` | `True` for the currently active version of a record |
| `delete_flag` | `delete_flag` | `True` if the record was deleted in the source. Only present when `source_type=SourceType.FULL` |
| `row_hash` | `row_hash` | SHA-256 hash of non-key columns (excluding `ignore_columns`) |
| `insert_date` | `insert_date` | Timestamp when this record version was first written to the target table; closing the version keeps it |
| `upsert_flag` | `upsert_flag` | `I` for inserts, `U` for updates |
| `latest_record_flag` | `latest_record_flag` | `True` for the most recent record per business key. Only present when `enable_latest_record_flag=True` |

Column names can be overridden via the `scd_columns` parameter using either `SCD2ColumnNames` (recommended — full IDE type hints) or a plain dict:

```python
from loadx import SCD2Loader, SCD2ColumnNames

# Using SCD2ColumnNames (recommended)
result_df = loader.transform(
    df_src=source_df,
    business_keys=["employee_id"],
    scd_columns=SCD2ColumnNames(
        valid_from="eff_start_date",
        valid_until="eff_end_date",
        active_flag="is_current",
    ),
)

# Using a dict (also supported)
result_df = loader.transform(
    df_src=source_df,
    business_keys=["employee_id"],
    scd_columns={
        "valid_from": "eff_start_date",
        "valid_until": "eff_end_date",
        "active_flag": "is_current",
    },
)
```

## Input Validation

Invalid input raises an error before any processing, so it can't silently change the SCD2 history:

- `source_type` must be `"full"` or `"incremental"` (or a `SourceType` member).
- `date_column` cannot be a business key, and `non_copy_fields` cannot include business keys or `date_column`.
- SCD2 output column names (including `upsert_flag`) must be unique and must not reuse internal processing names such as `deleted`.
- Every column in `ignore_columns` and `non_copy_fields` must exist in the source.
- Source columns must not reuse SCD2 output names (`valid_from`, `row_hash`, `upsert_flag`, ...) or internal names. Rename them, list them in `non_copy_fields`, or rename the output columns via `scd_columns`.
- Business keys and `date_column` must not be null.
- The snapshot column accepts Spark `DateType`, `TimestampType`, `TimestampNTZType`, or `StringType`. Dates and timestamp-without-time-zone values are converted to `TimestampType`; strings are parsed with Spark's timestamp cast (for example, `2024-01-01` or `2024-01-01T12:30:00.123456+05:30`). Dates become midnight in `spark.sql.session.timeZone`; strings without an offset and `timestamp_ntz` values also use that time zone. Explicit offsets are respected, and timestamp microseconds are preserved. Numeric epoch values and other types are rejected; convert them explicitly before calling the loader.
- Malformed strings raise `DataValidationError` with ANSI mode either enabled or disabled. Normalization runs before null, duplicate, freshness, and ordering checks. Equivalent strings denote the same snapshot: identical rows collapse, and differing attributes for the same key and instant raise a conflict. The output snapshot column and validity bounds use `TimestampType`, even when `spark.sql.timestampType` prefers `TIMESTAMP_NTZ`.
- Each business key can have at most one row per snapshot date. Exact duplicate rows are allowed and collapsed; rows with the same key and date but different values are rejected, because there is no deterministic way to choose between them.
- `df_tgt` must satisfy the [target contract](#target-contract).

## Common problems

Find the text of your error below. Values in the messages, such as column names and
dates, will differ. None of these errors changes rows in the table, so you can fix the
cause and run the load again.

### Snapshots and dates

| Error or symptom | Cause | Fix |
|---|---|---|
| `Source data (...) is older than target data (...)` | The table was already loaded with a later snapshot. | Load snapshots in date order. To add older history, load everything into a new table; see [History load](#history-load). |
| `Missing required columns: ['snapshot_date']` | The source has no column with the default date name, or a business key is misspelled. | Pass your column's name as `date_column`. If the data has no date, add one: `df.withColumn("snapshot_date", f.current_date())`, with `f` from `import pyspark.sql.functions as f`. |
| `contains a value that cannot be parsed as a timestamp` | The date is a string in a format such as `31/01/2024`. | Parse it first: `f.to_date("snapshot_date", "dd/MM/yyyy")`. |
| A corrected row does not appear, and there is no error | Rows dated on or before the latest `valid_from` in the table are ignored. | Send the correction with a later snapshot date. |

### Keys and duplicates

| Error or symptom | Cause | Fix |
|---|---|---|
| `have conflicting rows with different values` | One key has several different rows for the same snapshot date. | Keep one row per key and date, or add the column that tells the rows apart to `business_keys`. |
| `Source has different rows for the same business key` | `SCD1Loader` found several different rows for one key. | Pass only the latest row for each key. |
| `have a null value in business keys or date_column` | A key or date is empty. | Fix or filter out those rows. |
| `Different changes have the same business key and sequence` | `CDCLoader` cannot tell which of two changes came last. | Add a column to `sequence_columns` that orders them, such as a log position. |
| `Changes differ from the stored ...` with the same sequence or time | A change arrived in a later batch than another one with the same sequence. | Load all changes that share a sequence value in one batch. |
| `Target has more than one active record for business key(s)` | The table was changed outside loadx, two loads ran at once, or the key was changed. | Close the extra versions, use the original `business_keys`, and run one load at a time per table. |

### Columns and options

| Error or symptom | Cause | Fix |
|---|---|---|
| `Target DataFrame is missing columns: [...]` | The source has a new column. | Pass `add_new_columns=True` to `load()` to [add it to the table](#new-source-columns), or list it in `non_copy_fields` to leave it out. After adding it, keys with a value in the new column get a new version. |
| `Target DataFrame is missing columns: ['latest_record_flag']` | `enable_latest_record_flag` was switched on after the first load. | Leave it off, or rebuild the table with it on. |
| `Merge source is missing target columns: [...]` | The table has a column that the source no longer has. | Add it back to the source, for example as nulls: `df.withColumn("city", f.lit(None).cast("string"))`. Keys that had a value get a new version. |
| `delete_flag` is reported missing | `source_type` differs from earlier loads. | Use the same `source_type` for every load of a table. |
| `Source columns use names reserved for SCD2 output or processing` | A source column is called, for example, `valid_from`. | Rename it, or rename the output column with `scd_columns`. |
| `Unknown scd_columns keys: [...]` | A key in the `scd_columns` dict is misspelled. | Use one of the valid keys listed in the message. |
| `Map columns cannot be compared for changes: [...]` | Spark cannot compare maps or remove duplicate rows that contain them. | Convert the column, for example with `f.to_json("tags")`, or for SCD2 list it in `non_copy_fields` to leave it out. |
| `Target has rows with active_flag = true whose valid_until differs from open_end_date` | `open_end_date` or the Spark session time zone differs from earlier loads. | Use the values the table was written with. |
| `Unknown values in operation column` | The change feed uses codes loadx does not know. | Describe them with `CDCOperations`. |
| `Source and target columns differ` | `SCD1Loader`, `OverwriteLoader` or `CDCLoader.load_scd1()` got different columns from the table's. | Make the column names match. The order does not matter. For new source columns, pass `add_new_columns=True`. |
| `Source has rows that do not match replace_where` | Some source rows are outside the slice being replaced. | Filter the source with the same condition. |

### Spark and tables

| Error or symptom | Cause | Fix |
|---|---|---|
| `Failed to find the data source: delta` | The Spark session has no Delta support. | Run on Databricks, or [set up Delta](https://docs.delta.io/latest/quick-start.html) in your session. |
| `SCHEMA_NOT_FOUND` | loadx creates tables but not schemas. | Run `CREATE SCHEMA` first, or check the name. |
| `must be an unquoted table identifier` | The table name has backticks, an empty part or more than three parts. | Pass `catalog.schema.table` without backticks. |
| `Empty dataframe, exiting ... load` | The source has no rows. | Check the filter or path that produced it. To skip empty batches, catch `EmptyDataExceptionError`. |
| `TABLE_OR_VIEW_NOT_FOUND` when running `script.preview` | The preview reads the target table, which does not exist yet. | Run the first statement of the script to create it, or run the full load. |
| `loadx: ...` when running generated SQL | The script found invalid source or target data. | The text after `loadx:` names the problem. The causes are the same as above. |

## Exceptions

All exceptions below are subclasses of `ValueError` except `EmptyDataExceptionError` and `OldDataExceptionError`.

| Exception | Raised When |
|---|---|
| `EmptyDataExceptionError` | Source DataFrame is empty |
| `OldDataExceptionError` | Source snapshot date is older than the latest target date |
| `BusinessKeysEmptyError` | No business keys provided |
| `ConfigurationError` | Invalid parameters, such as an unknown `source_type` or colliding output column names |
| `DataValidationError` | Invalid source or target data: missing or reserved columns, null keys or dates, conflicting rows for the same key and snapshot date, or duplicate active target records |
