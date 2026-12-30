# Append

`AppendLoader` adds rows to a table and leaves the existing ones alone. Use it for rows that
never change once written, such as events or log records:

```python
from loadx import AppendLoader

loader = AppendLoader(spark)
loader.load(df_events, "silver.events")
```

!!! warning "Loading the same rows twice stores them twice"

    Append has no key, so it cannot tell a repeated load from new rows. If a job may run
    again for the same data, use one of these instead:

    - [Overwrite one slice](overwrite.md#replace-one-slice), such as a day, when each load
      holds the whole slice.
    - [SCD1](scd1.md), when the rows have a key.

An empty source is allowed and adds no rows.

## Options

| Option | Default | What it does |
|---|---|---|
| `add_new_columns` | `False` | Adds [new source columns](../guides/new-columns.md) to the table |

The source needs the same column names as the table, in any order. Values are converted to
the table's types, and one that [does not fit](../reference/input-validation.md#types) raises
an error.

Signatures and types are in the [API reference](../api/append/loader.md).
