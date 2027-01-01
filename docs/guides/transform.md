# Merge rows yourself

`transform()` works out the same changes as `load()` but writes nothing. Use it when the table
is not a Delta table, or when you want to write the merge. To only look at the changes of a Delta table, use
[`preview()`](../load/index.md#preview-a-load).

```python
from loadx import SCD2Loader

loader = SCD2Loader(spark)
target = loader.transform(day1, business_keys="employee_id")
```

Without a target, the result is the complete first table. It works with any Spark session.

## Get the next changes

Pass the current table as `df_tgt`:

```python
changes = loader.transform(day2, business_keys="employee_id", df_tgt=target)
```

With the [quickstart](../quickstart.md) data, you get three rows:

<div class="data" markdown>

| employee_id | department | valid_from | valid_until | active_flag | upsert_flag |
|---|---|---|---|---|---|
| 1 | Engineering | 2024-01-01 | 2024-01-02 | `false` | `U`: close this version |
| 1 | Marketing | 2024-01-02 | 9999-12-31 | `true` | `I`: insert this version |
| 3 | Finance | 2024-01-02 | 9999-12-31 | `true` | `I`: insert this key |

</div>

Bob is unchanged, so he is not in the result.

!!! warning "Do not overwrite the table with this result"

    It holds only the rows to merge. Overwriting would lose every unchanged row.

To apply it, match on the business keys plus `valid_from`. Update the `U` rows and insert the
`I` rows.

## Target contract

`df_tgt` is the table built from earlier results. You can pass all of it, including closed
versions.

| Rule | Detail |
|---|---|
| **Columns** | The source columns you keep, plus `valid_from` and `valid_until`. `snapshot_date` is optional. |
| **One active row per key** | More than one raises `DataValidationError`. |
| **Active rows** | `valid_until` equals `open_end_date`, or is null when `open_end_date=None`. Use the same value for every load. |
| **Validity options** | Use the same `validity_type` and `validity_end` for every load. |
| **Order** | A source older than the latest target date raises `OldDataExceptionError`. Rows dated before the latest `valid_from` are ignored, and rows on that date must match the target. |
| **Latest flag** | With `enable_latest_record_flag=True`, pass the complete history with all SCD2 columns. A key that comes back also returns a `U` row that clears the old flag. |

!!! note "One case only `load()` can catch"

    If the previous load changed nothing, the table holds no trace of its date. `transform()`
    then cannot tell that a snapshot is late.

## Stored hashes

`row_hash` is SHA-256 over JSON, with sorted column names and explicit nulls. It leaves out the
business keys, the snapshot date and `ignore_columns`. Keep column names and types the same
between loads.

Version 0.2.0 changed this format, so hashes stored by earlier versions differ. loadx
recalculates hashes on both sides, so this creates no extra versions. Unchanged rows keep their
old hash until they are rewritten. If you compare stored hashes outside loadx, update them
first.

## Options

`transform()` takes `df_tgt` plus the [options of `load()`](../load/scd2.md#options), except
`add_new_columns` and `full_history`. Signatures and types are in the [API reference](../api/scd2/loader.md).
