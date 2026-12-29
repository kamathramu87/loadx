# Generate SQL

`generate_scd2_sql()` writes the SCD2 load as a Spark SQL script. Anyone can read it and run
it without Python, for example in a Databricks SQL warehouse.

```python
from loadx import generate_scd2_sql

script = generate_scd2_sql(
    source_table="staging.employee",
    target_table="gold.dim_employee",
    columns=spark.table("staging.employee").columns,
    business_keys="employee_id",
)

print(script)
```

Copy the output into a SQL editor or save it as a `.sql` file. It creates the table if it is
missing, checks the data and merges the changes. Use the same script for every load. The table
matches what `load()` writes, including `row_hash`.

## Preview the changes

`script.preview` is a read-only query that shows what the load would write:

```python
print(script.preview)
```

`upsert_flag` is `I` for a new version and `U` for an existing one that gets closed. No rows
means nothing would change. The target table must exist.

## Errors

Invalid data, such as null keys or an old snapshot, stops the script with a message that
starts with `loadx:`. The [common problems](../reference/common-problems.md) are the same.

## Limits

- **The column list is fixed.** Generate the script again when the source columns change.
- **One late snapshot can slip through.** If the load before it changed nothing, the script
  cannot tell that the snapshot is late. `load()` can.
- **There is no limit on deletes.** `max_delete_fraction` only works with `load()`.
- **Types are not converted.** Columns must have the types of the target, with struct fields in
  the same order. Only the size of integers and the number of digits before the decimal point
  may differ. Cast other columns in a view and load from that.
- **Extra columns in the table** are left null for new rows instead of being rejected.

Signatures and types are in the [API reference](../api/scd2/sql.md).
