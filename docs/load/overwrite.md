# Overwrite

`OverwriteLoader` replaces a whole table, such as a small lookup table:

```python
from loadx import OverwriteLoader

loader = OverwriteLoader(spark)
loader.load(df_countries, "gold.country")
```

## Replace one slice

Pass a SQL condition to replace only the rows that match it:

```python
loader.load(
    df_orders,
    "gold.orders",
    replace_where="order_date = '2026-01-31'",
)
```

Every other day stays as it is. Every source row must match the condition, so running the
same load twice does not add rows. The table does not need to be partitioned.

!!! note "An empty source never clears a table"

    It raises `EmptyDataExceptionError` instead.

## Options

| Option | Default | What it does |
|---|---|---|
| `replace_where` | `None` | SQL condition for the rows to replace. Without it, the whole table is replaced |
| `add_new_columns` | `False` | Adds [new source columns](../guides/new-columns.md) to the table |

The source needs the same column names as the table, in any order. Values are converted to
the table's types, and one that [does not fit](../reference/input-validation.md#types) raises
an error.

Signatures and types are in the [API reference](../api/overwrite/loader.md).
