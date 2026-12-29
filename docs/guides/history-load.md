# Load past snapshots

To build a table from an archive, pass all snapshots in one DataFrame. loadx works through
them in date order and creates a version for every change.

```python
past_snapshots = day1.unionByName(day2)  # or spark.read of your archive

loader.load(past_snapshots, "gold.dim_employee_history", business_keys="employee_id")
```

You get the same versions as loading the snapshots one at a time. Only `insert_date` differs,
because everything is written at once. Afterwards, load new snapshots into the table as usual.

## Rules

- **Keep the date on every row.** Each key can have one row per date.
- **Use complete snapshots.** A key missing from one is closed as deleted on that date. For an
  archive of changed rows only, use [`SourceType.INCREMENTAL`](../load/scd2.md#partial-snapshots).
- **Load the oldest history first.** You can split a long archive into several calls, if each
  one holds later dates than the one before.

!!! warning "Older history cannot be added later"

    A batch that is entirely older than the last load raises `OldDataExceptionError`. If a
    batch also holds newer snapshots, its older ones are **skipped without an error**. To add
    earlier history, load everything into a new table.
