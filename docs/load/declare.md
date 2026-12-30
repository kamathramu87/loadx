# Declare a table

`@loadx.table` keeps a table's name, key and strategy next to the function that returns its
rows.

```python
import loadx


@loadx.table(
    name="gold.dim_employee",
    primary_key="employee_id",
    write_strategy="scd2",
)
def dim_employee():
    return spark.table("staging.employee")


dim_employee.load()
```

Nothing is written until you call `dim_employee.load()`, which returns a
[summary of what it did](index.md#see-what-a-load-did).
`dim_employee.preview()` returns the [rows it would write](index.md#preview-a-load), and
`dim_employee()` only returns the function's DataFrame, which is useful in tests.

## Strategies

| `write_strategy` | What it does | Loader it uses |
|---|---|---|
| `"scd2"` | Keeps every version | [`SCD2Loader.load()`](scd2.md) |
| `"scd1"` | Updates rows in place | [`SCD1Loader.load()`](scd1.md) |
| `"overwrite"` | Replaces the table or a slice of it | [`OverwriteLoader.load()`](overwrite.md) |
| `"append"` | Adds rows and keeps the existing ones | [`AppendLoader.load()`](append.md) |
| `"cdc_scd1"` | Applies a change feed, latest values only | [`CDCLoader.load_scd1()`](cdc.md) |
| `"cdc_scd2"` | Applies a change feed with history | [`CDCLoader.load_scd2()`](cdc.md) |

`primary_key` is one column or a list, and is called `business_keys` in the loaders.
`"overwrite"` and `"append"` do not use a key, so they reject one. The two change feed
strategies need `sequence_columns`.

## Add options

Give any other option of the loader in the same place:

```python
@loadx.table(
    name="gold.dim_employee",
    primary_key="employee_id",
    write_strategy="scd2",
    date_column="snapshot_date",
    ignore_columns=["updated_at"],
    add_new_columns=True,
)
def dim_employee(day):
    return spark.table("staging.employee").where(f"snapshot_date = '{day}'")


dim_employee.load("2026-01-31")
```

Arguments of `load()` and `preview()` go to your function. A wrong strategy, an unknown option or a missing
key raises an error when the function is declared, before any data is read.

## If you know dlt

The decorator and `primary_key` work in a similar way. These parts differ:

- `write_strategy` is a single word instead of a `write_disposition`.
- The function must `return` one DataFrame instead of using `yield`.
- There is no pipeline to run.

## Next

- [Build a table in steps](../guides/steps.md) when the query is complex.
- [Run SQL files](../guides/sql-files.md) if you write each step in its own file.
- [Generate SQL](../guides/generate-sql.md) for the whole load.

Signatures and types are in the [API reference](../api/declarative.md).
