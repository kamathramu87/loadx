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

!!! info "Not in version 0.3.0"

    `validity_type` and `validity_overlap` come with the next release.

Two options control `valid_from` and `valid_until`. For a row that changed on 1 March, the old
version ends at:

| | `validity_overlap=True` (default) | `validity_overlap=False` |
|---|---|---|
| `validity_type="timestamp"` (default) | `2024-03-01 00:00:00` | `2024-02-29 23:59:59` |
| `validity_type="date"` | `2024-03-01` | `2024-02-29` |

The new version starts on `2024-03-01` in every case. With overlap, a version ends at the
moment the next one starts. Without it, a version ends one second or one day earlier.

```python
loader.load(
    df_employees,
    "gold.dim_employee",
    business_keys="employee_id",
    validity_type="date",
    validity_overlap=False,
)
```

Use the same values for every load of a table. How you
[query a date](../reference/output-columns.md#find-the-version-on-a-date) depends on the overlap.

loadx rejects source dates that these columns cannot hold exactly:

- **Dates** must have no time of day. Convert a timestamp first, with `f.to_date("snapshot_date")`.
- **Timestamps without overlap** must be whole seconds. Truncate them first, with
  `f.date_trunc("second", "snapshot_date")`.

??? info "Use a table that already has no overlap"

    `load()` records `validity_overlap=False` in the table property `loadx.validity_overlap`
    and rejects loads that do not match it. If something else created your table, set the
    property yourself before the first load:

    ```sql
    ALTER TABLE gold.dim_employee SET TBLPROPERTIES ('loadx.validity_overlap' = 'false')
    ```

## Flag the latest version

`active_flag` is `false` for a deleted key. To find the last known version of every key,
deleted or not, set `enable_latest_record_flag=True` from the first load. It adds
`latest_record_flag`.

## Late snapshots

A snapshot older than the last load raises `OldDataExceptionError`, even if that load changed
nothing. Loading the latest snapshot again is safe.

??? info "How loadx remembers the last load"

    `load()` stores the latest snapshot date in the table property
    `loadx.last_snapshot_micros`. Setting it needs permission to alter the table (`MODIFY`
    in Unity Catalog). Tables written by earlier versions get it on their next load.

    To replay older snapshots on purpose, first remove the newer versions from the table.
    Then run `ALTER TABLE ... UNSET TBLPROPERTIES ('loadx.last_snapshot_micros')`.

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
| `validity_overlap` | `True` | `False` ends a version one second or one day [before the next one starts](#dates-timestamps-and-overlap) |
| `enable_latest_record_flag` | `False` | Adds `latest_record_flag` |
| `add_new_columns` | `False` | Adds [new source columns](../guides/new-columns.md) to the table |

Signatures and types are in the [API reference](../api/scd2/loader.md).

## What's next

- [Load past snapshots](../guides/history-load.md) to build a table from an archive.
- [Generate SQL](../guides/generate-sql.md) to run the load without Python.
- [Merge rows yourself](../guides/transform.md) if you do not want loadx to write.
