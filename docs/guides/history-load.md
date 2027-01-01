# Load past snapshots

If one table holds all your snapshots, with a date on every row, pass it as it is. loadx works
through the dates in order and creates a version for every change. You don't need to loop over
the dates or union DataFrames.

```python
loader.load(
    spark.table("staging.employee_snapshots"),
    "gold.dim_employee",
    business_keys="employee_id",
    full_history=True,
)
```

You get the same versions as loading the snapshots one at a time. `insert_date` differs,
because everything is written at once, and so does `row_hash` in versions from before a column
was added. Afterwards, load each new snapshot without
`full_history`.

## Rebuild a table

With `full_history=True`, an existing table is built again from the source, in one atomic
write. Use it to:

- add history from before the table's first snapshot
- add a snapshot that arrived late
- correct past rows
- repair a table that was changed by hand

The table keeps its columns, types, partitions and properties. Every row is replaced, so
`insert_date` becomes the time of the rebuild. Call `preview()` with the same arguments to see
the rows first. With `add_new_columns`, the columns are added before the
write and stay if it fails. To undo a rebuild, [restore the table](../load/scd2.md#replay-older-snapshots).

Without `full_history`, rows older than the table's newest version are **skipped without an
error**, and a source that is entirely older raises `OldDataExceptionError`.

## Turn it on for one run

With `@loadx.table`, set it from a job parameter:

```python
full_history = dbutils.widgets.get("full_history") == "true"


@loadx.table(
    name="gold.dim_employee",
    primary_key="employee_id",
    write_strategy="scd2",
    full_history=full_history,
)
def dim_employee(run_date):
    snapshots = spark.table("staging.employee_snapshots")
    return snapshots if full_history else snapshots.where(f"snapshot_date = '{run_date}'")
```

## Rules

- **Pass every snapshot.** A source that starts after the table's first version, or ends before
  its last load, is rejected and the table stays as it was. loadx cannot see a snapshot missing
  in between.
- **Include every key.** A key that no snapshot holds is removed from the table with its
  history. Set [`max_delete_fraction`](../load/scd2.md#guard-against-incomplete-snapshots) to
  limit how many, for example `0` for none.
- **Use the same options as before**, such as `validity_end` and `open_end_date`.
- **Keep the date on every row.** Each key can have one row per date.
- **Use complete snapshots.** A key missing from one is closed as deleted on that date. For an
  archive of changed rows only, use [`SourceType.INCREMENTAL`](../load/scd2.md#partial-snapshots).
