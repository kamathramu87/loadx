# Choose a strategy

Start at the top and stop at the first yes.

<div class="decision-tree" markdown>

1.  **Does the source list inserts, updates and deletes?**
    Debezium, AWS DMS and Delta change data feed do.

    - Yes, and old values matter: [CDC with history](cdc.md), `load_scd2()`
    - Yes, latest values only: [CDC without history](cdc.md), `load_scd1()`

2.  **Do you need the old values when a row changes?**
    For example, the department an employee was in last year.

    - Yes: [Keep history (SCD2)](scd2.md)

3.  **Does every load bring only new rows that never change?**
    Events and log records do, if no load is ever repeated.

    - Yes: [Append](append.md)

4.  **Should each load replace the whole table, or a whole slice of it?**
    A slice is a part such as one day. Rows missing from the source go away.

    - Yes: [Overwrite](overwrite.md)

5.  **Otherwise, update the rows by key**
    Changed rows are updated, new ones are added and missing ones stay.

    - Use: [Update in place (SCD1)](scd1.md)

</div>

## Compare them

| | SCD2 | SCD1 | Overwrite | Append | CDC |
|---|---|---|---|---|---|
| **Changed row** | New version | Updated | Replaced | Added next to the old one | Updated or new version |
| **Row missing from the source** | Closed as deleted[^1] | Kept | Removed | Kept | Kept |
| **Needs a key** | Yes | Yes | No | No | Yes |
| **Needs a date or order** | Yes | Optional | No | No | Yes |
| **Same load twice** | No change | No change | No change | Rows added again | No change |

[^1]: With full snapshots, the default. See [partial snapshots](scd2.md#partial-snapshots).

## What they share

- The table name is `table`, `schema.table` or `catalog.schema.table`, without backticks.
- The first load creates the table. Its schema must already exist.
- Rows are written in one atomic step.
- `add_new_columns=True` adds [new source columns](../guides/new-columns.md).

## Preview a load

`preview()` takes the same arguments as `load()` and returns the rows it would write. Nothing
is written, and the same checks run:

```python
loader.preview(source, "gold.dim_employee", "employee_id").show()
```

With the [quickstart](../quickstart.md) data for day 2, using SCD2:

<div class="data" markdown>

| _change_type | employee_id | department | valid_from | valid_until |
|---|---|---|---|---|
| `update` | 1 | Engineering | 2024-01-01 | 2024-01-02 |
| `insert` | 1 | Marketing | 2024-01-02 | 9999-12-31 |
| `insert` | 3 | Finance | 2024-01-02 | 9999-12-31 |

</div>

- `insert` and `update` rows show the new values, and `delete` rows the values that go away.
- SCD2 closes a version with an `update`, also when the key was deleted. With
  `enable_latest_record_flag`, a key that comes back also updates its last closed version.
- An overwrite shows every row it replaces as `delete`, even if the same row comes back.
- For a change feed, use `preview_scd1()` or `preview_scd2()`.

!!! note "`load()` works the rows out again"

    If the source or the table changes after the preview, the load can write other rows. To
    load what you reviewed, save the source to a table first, use that table for both, and let
    nothing else write to the target in between. Only `insert_date` then differs.

## See what a load did

Every load returns a `LoadSummary`:

```python
summary = loader.load(source, "gold.dim_employee", "employee_id")

summary.rows_inserted
summary.rows_updated
summary.rows_deleted
summary.duration_seconds
summary.version  # Delta version, if known
summary.table    # DataFrame with the complete table
```

The counts are rows of the table, not of the source. Rows that stay the same are left
out, except in overwrites, which count every row they replace.

| Load | Inserted | Updated | Deleted |
|---|---|---|---|
| First load of a table | All rows | 0 | 0 |
| SCD2, and CDC with `load_scd2()` | New versions | Closed versions[^2] | 0 |
| SCD1 | New keys | Changed rows | 0 |
| CDC with `load_scd1()` | New keys | Changed rows | Deleted rows |
| Overwrite with `replace_where` | New rows | 0 | Replaced rows |
| Overwrite of a whole table, and SCD2 with `full_history` | New rows | 0 | Unknown |
| Append | New rows | 0 | 0 |

[^2]: Because the key changed or was deleted. With `enable_latest_record_flag`, a key that
    comes back also updates its last closed version.

`None` means unknown, not zero. For appends, overwrites and first loads, the counts come from
the table's history. They are unknown if you may not read it. For appends and overwrites, they
are also unknown if your Spark session sets its own `userMetadata` for commits, which loadx
leaves in place. Merges into an existing table do not report `version`.

!!! warning "Run one load at a time per table"

    loadx reads the table before it merges, so two loads running at once can conflict.

You can also [declare a table](declare.md) with its key and strategy on a function. That function can
[join several steps](../guides/steps.md) or [run your SQL files](../guides/sql-files.md).
