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
- Rows are written in one atomic step, and `load()` returns the complete table.
- `add_new_columns=True` adds [new source columns](../guides/new-columns.md).

!!! warning "Run one load at a time per table"

    loadx reads the table before it merges, so two loads running at once can conflict.

You can also [declare a table](declare.md) with its key and strategy on a function.
