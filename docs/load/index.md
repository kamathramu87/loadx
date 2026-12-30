# Choose a strategy

Two questions decide it: what does your source hold, and do you need old values?

| Your source holds | Latest values only | Full history |
|---|---|---|
| Rows, as a snapshot or only the changed ones | [SCD1](scd1.md) | [SCD2](scd2.md) |
| Insert, update and delete records | [CDC](cdc.md) with `load_scd1()` | [CDC](cdc.md) with `load_scd2()` |
| Rows that replace a table or a slice of it | [Overwrite](overwrite.md) | |
| Only new rows that never change, such as events | [Append](append.md) | |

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
| Overwrite of a whole table | New rows | 0 | Unknown |
| Append | New rows | 0 | 0 |

[^2]: Because the key changed or was deleted. With `enable_latest_record_flag`, a key that
    comes back also updates its last closed version.

`None` means unknown, not zero. For appends, overwrites and first loads, the counts come from
the table's history. They are unknown if you may not read it. For appends and overwrites, they
are also unknown if your Spark session sets its own `userMetadata` for commits, which loadx
leaves in place. Merges into an existing table do not report `version`.

!!! warning "Run one load at a time per table"

    loadx reads the table before it merges, so two loads running at once can conflict.

You can also [declare a table](declare.md) with its key and strategy on a function.
