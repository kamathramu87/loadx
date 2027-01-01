# Keep history (SCD2)

`SCD2Loader` never forgets a value. When a row changes, it closes the old version and adds
a new one.

```python
from loadx import SCD2Loader

loader = SCD2Loader(spark)
loader.load(df_employees, "gold.dim_employee", business_keys="employee_id")
```

The source needs a date on every row, in `snapshot_date` unless you set `date_column`. That
date becomes `valid_from`.

## Deleted rows

By default, each snapshot is complete. A key missing from the new snapshot is closed on that
snapshot's date, with `delete_flag` set to `true`. If the key comes back, it gets a new
version.

### Guard against incomplete snapshots

If an extract breaks off halfway, every missing key would be closed. Set
`max_delete_fraction` to stop such a load before it writes anything:

```python
loader.load(
    df_employees,
    "gold.dim_employee",
    business_keys="employee_id",
    max_delete_fraction=0.1,
)
```

Here, a load fails with `DataValidationError` if more than 10% of the active keys disappear
from one snapshot to the next. The check reads the source once more. With
[`full_history`](../guides/history-load.md), it also fails if more than 10% of the table's keys
are in no snapshot at all.

## Partial snapshots

If the source holds only new and changed rows, say so. Missing keys are then left alone, and
the table has no `delete_flag`:

```python
from loadx import SourceType

loader.load(
    df_changed_rows,
    "gold.dim_supplier",
    business_keys="supplier_id",
    source_type=SourceType.INCREMENTAL,
)
```

Use the same `source_type` for every load of a table.

## Ignore a column

An audit column such as `updated_at` changes on every run. Ignore it, and it no longer
creates versions:

```python
loader.load(
    df_products,
    "gold.dim_product",
    business_keys="product_id",
    ignore_columns=["updated_at"],
)
```

To leave a column out of the table altogether, use `non_copy_fields`.

## Rename the added columns

```python
from loadx import SCD2ColumnNames

loader.load(
    df_stores,
    "gold.dim_store",
    business_keys="store_id",
    scd_columns=SCD2ColumnNames(
        valid_from="eff_start_date",
        valid_until="eff_end_date",
        active_flag="is_current",
    ),
)
```

Use the same names for every load. A plain dict works too. See
[output columns](../reference/output-columns.md) for the full list.

## Dates, timestamps and overlap

Two options control `valid_from` and `valid_until`. For a row that changed on 1 March, the old
version ends at:

| | `validity_end="exclusive"` (default) | `validity_end="inclusive"` |
|---|---|---|
| `validity_type="timestamp"` (default) | `2024-03-01 00:00:00` | `2024-02-29 23:59:59` |
| `validity_type="date"` | `2024-03-01` | `2024-02-29` |

The new version starts on 1 March in every case. With an exclusive end, the two versions overlap:
one ends where the next one starts. With an inclusive end, there is no overlap: a version ends
one second or one day earlier.

```python
loader.load(
    df_employees,
    "gold.dim_employee",
    business_keys="employee_id",
    validity_type="date",
    validity_end="inclusive",
)
```

Use the same values for every load of a table. The end decides how you
[query a date](../reference/output-columns.md#find-the-version-on-a-date).

loadx rejects source dates that these columns cannot hold exactly:

- **Dates** must have no time of day. Convert a timestamp first, with `f.to_date("snapshot_date")`.
- **Timestamps with an inclusive end** must be whole seconds. Truncate them first, with
  `f.date_trunc("second", "snapshot_date")`.

## Flag the latest version

`active_flag` is `false` for a deleted key. To find the last known version of every key,
deleted or not, set `enable_latest_record_flag=True` from the first load. It adds
`latest_record_flag`.

## Late snapshots

A snapshot older than the last load raises `OldDataExceptionError`, even if that load changed
nothing. Loading the latest snapshot again is safe.

If a date has already started new versions, different rows for that date raise
`DataValidationError`. Send corrections with a later date.

??? info "How loadx remembers the last load"

    `load()` stores the latest snapshot date in the table property
    `loadx.last_snapshot_micros`. Setting it needs permission to alter the table (`MODIFY`
    in Unity Catalog). Tables written by earlier versions get it on their next load.

## Replay older snapshots

To undo a bad load, restore the table to its state before that load. Deleting the newer
versions is not enough, because the versions they replaced would stay closed.

1. Run `DESCRIBE HISTORY gold.dim_employee`. Find the last version before the bad load
   started. A load can add two versions: a `MERGE`, then a `SET TBLPROPERTIES` that records
   the snapshot date. Pick the one after both.
2. Run `RESTORE TABLE gold.dim_employee TO VERSION AS OF <version>`.
3. Load the snapshots again in date order.

Delta can only restore versions whose files `VACUUM` has not removed. For anything older,
[rebuild the table](../guides/history-load.md#rebuild-a-table) from all its snapshots.

## Options

| Option | Default | What it does |
|---|---|---|
| `business_keys` | required | One column or a list that identifies a row |
| `date_column` | `"snapshot_date"` | Date of each row. A date, a timestamp or a [string Spark can parse](../reference/input-validation.md#dates) |
| `source_type` | `SourceType.FULL` | `FULL` for complete snapshots, `INCREMENTAL` for changed rows only |
| `ignore_columns` | `None` | Columns whose changes do not create a version |
| `non_copy_fields` | `None` | Source columns to leave out of the table |
| `scd_columns` | `None` | Other names for the added columns |
| `open_end_date` | `9999-12-31` | `valid_until` of active rows. `None` stores null. Use the same value for every load |
| `validity_type` | `"timestamp"` | Type of `valid_from` and `valid_until`: [`"timestamp"` or `"date"`](#dates-timestamps-and-overlap) |
| `validity_end` | `"exclusive"` | `"inclusive"` ends a version one second or one day [before the next one starts](#dates-timestamps-and-overlap) |
| `enable_latest_record_flag` | `False` | Adds `latest_record_flag` |
| `add_new_columns` | `False` | Adds [new source columns](../guides/new-columns.md) to the table |
| `full_history` | `False` | [Builds the whole table again](../guides/history-load.md#rebuild-a-table) from a source with every snapshot |
| `max_delete_fraction` | `None` | Largest share of keys, from 0 to 1, that may [disappear between two snapshots](#guard-against-incomplete-snapshots) |

Signatures and types are in the [API reference](../api/scd2/loader.md).

## What's next

- [Load past snapshots](../guides/history-load.md) to build a table from an archive.
- [Generate SQL](../guides/generate-sql.md) to run the load without Python.
- [Merge rows yourself](../guides/transform.md) if you do not want loadx to write.
