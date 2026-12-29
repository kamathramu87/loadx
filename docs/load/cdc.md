# Apply a change feed (CDC)

Use `CDCLoader` when the source lists what happened to each row: one insert, update or
delete record at a time. Debezium, AWS DMS and Delta change data feed all write such records.

```python
from loadx import CDCLoader

df_changes = spark.createDataFrame(
    [
        ("I", 1, "Alice", "Engineering", "2024-01-01 09:00:00", 101),
        ("I", 2, "Bob", "Sales", "2024-01-01 09:00:00", 102),
        ("U", 1, "Alice", "Marketing", "2024-01-02 14:30:00", 103),
        ("D", 2, None, None, "2024-01-03 08:15:00", 104),
    ],
    ["op", "employee_id", "name", "department", "changed_at", "log_position"],
)

loader = CDCLoader(spark)
```

=== "Latest values only"

    ```python
    loader.load_scd1(
        df_changes,
        "gold.employee",
        business_keys="employee_id",
        sequence_columns=["changed_at", "log_position"],
    )
    ```

    Alice is in Marketing. Bob is removed.

=== "Full history"

    ```python
    loader.load_scd2(
        df_changes,
        "gold.employee_history",
        business_keys="employee_id",
        sequence_columns=["changed_at", "log_position"],
    )
    ```

    Alice has two versions. Bob's version is closed, with `delete_flag` set to `true`.

Repeating a batch changes nothing, and an empty batch is allowed.

## Order the changes

`sequence_columns` says which change came last, so a batch can hold many changes per key in
any row order. Add a second column, such as a log position, if two changes can share a time.

For `load_scd2()`, the first column must be the time of the change. It becomes `valid_from`.

## Prepare the records

- **Send complete rows.** An update with only the changed columns would write nulls into the
  others.
- **Flatten nested records.** For Debezium, select the key, the fields of `after` and the
  operation. Take the key from `before` for deletes.
- **Drop Debezium's empty messages**, which it sends to Kafka after each delete.

## Operation codes

loadx reads the operation from `op`, or from the column you name in `operation_column`. These
codes work as they are:

| Codes | Example source |
|---|---|
| `I`, `U`, `D` | AWS DMS |
| `c`, `r`, `u`, `d` | Debezium |
| `insert`, `update`, `delete` | Written-out names |
| `_change_type` values | Delta change data feed |

Describe any others with `CDCOperations` and pass it as `operations`. For SQL Server:

```python
from loadx import CDCOperations

# 1 delete, 2 insert, 3 row before the update, 4 row after the update
sql_server = CDCOperations(upsert=("2", "4"), delete=("1",), ignore=("3",))
```

## Late changes

| The change is | `load_scd1()` | `load_scd2()` |
|---|---|---|
| Older than the key's stored row | Skipped | Skipped, and not added to the history |
| Older than a delete from an earlier batch | **Adds the row again** | Skipped |
| Different, with the same sequence as the stored row | Error | Error if the time is the same |

!!! warning "Load batches in order with `load_scd1()`"

    It keeps nothing for deleted keys, so a late change can bring a deleted row back.

For `load_scd2()`, load all changes that a key has at one time in the same batch.

## Stream from a table

Call the loader in `foreachBatch`, with the session of the batch:

```python
def apply_changes(batch, batch_id):
    CDCLoader(batch.sparkSession).load_scd1(
        batch,
        "gold.employee_copy",
        business_keys="employee_id",
        sequence_columns=["_commit_timestamp", "_commit_version"],
        operation_column="_change_type",
    )


(
    spark.readStream.option("readChangeFeed", "true")
    .table("staging.employee_source")
    .writeStream.foreachBatch(apply_changes)
    .option("checkpointLocation", "/Volumes/main/default/checkpoints/employee")
    .trigger(availableNow=True)
    .start()
)
```

## Continue an existing table

**With history:** `load_scd2()` can continue a table that `SCD2Loader` built from full
snapshots. Rename your time column to the table's snapshot date column, and pass it first in
`sequence_columns`. Changes up to the last snapshot date are skipped.

**Without history:** `load_scd1()` needs the sequence columns in the table. Add them with
`ALTER TABLE ... ADD COLUMNS`. Rows without a value count as older than any change.

## Options

| Option | Default | What it does |
|---|---|---|
| `business_keys` | required | One column or a list that identifies a row |
| `sequence_columns` | required | Columns that order the changes of a key, most significant first |
| `operation_column` | `"op"` | Column that says what each record does |
| `operations` | `None` | A `CDCOperations` for other codes |
| `non_copy_fields` | `None` | Source columns to leave out of the table |
| `add_new_columns` | `False` | Adds [new source columns](../guides/new-columns.md) to the table |

`load_scd2()` also takes `ignore_columns`, `open_end_date`, `scd_columns`,
`enable_latest_record_flag`, `validity_type` and `validity_overlap`, which work
[as in SCD2](scd2.md#options).

To store dates from a feed with times, put a date column first in `sequence_columns` and the
time after it. The last change of each day then becomes the version. Load all changes of a day
in one batch.

Signatures and types are in the [API reference](../api/cdc/loader.md).
