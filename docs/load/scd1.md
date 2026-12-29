# Update in place (SCD1)

`SCD1Loader` keeps one row per key with the latest values, such as a customer's current
phone number.

```python
from loadx import SCD1Loader

loader = SCD1Loader(spark)
loader.load(df_customers, "gold.dim_customer", business_keys="customer_id")
```

- **Changed rows** are updated.
- **New keys** are inserted.
- **Missing keys** stay in the table, so the source can hold all rows or only the changed
  ones. Rows are never deleted.

The table has the source columns only. loadx adds no dates, hashes or flags.

## Load several snapshots at once

Set `date_column` when the source holds more than one row per key:

```python
loader.load(
    df_all_snapshots,
    "gold.dim_customer_latest",
    business_keys="customer_id",
    date_column="snapshot_date",
)
```

The newest row of each key wins, and the table stores its date. A row older than the stored
one is skipped, so you can load snapshots together or one by one, in any order. Loading the
same date again replaces the row, which lets you correct a snapshot.

!!! note "Adding `date_column` to an existing table"

    Add the column to the table first. Rows with a null date count as older than any
    snapshot.

## Duplicate rows

Exact duplicates are collapsed. Different rows for the same key raise
`DataValidationError`. With `date_column`, this applies only to the newest date.

## Options

| Option | Default | What it does |
|---|---|---|
| `business_keys` | required | One column or a list that identifies a row |
| `date_column` | `None` | Keeps the newest row of each key by this column |
| `add_new_columns` | `False` | Adds [new source columns](../guides/new-columns.md) to the table |

Dates can be Spark dates, timestamps or strings that Spark can parse, and keep their type.
Null and invalid dates raise an error.

Signatures and types are in the [API reference](../api/scd1/loader.md).
