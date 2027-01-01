# Generate SQL

A table declared with [`@loadx.table`](../load/declare.md) can write its whole load as a Spark SQL
script. Anyone can read it and run it without Python, for example in a Databricks SQL warehouse.

```python
script = dim_customer.generate_sql(run_date)

print(script)
```

The script holds [every step](steps.md) of the table's function, in SQL or PySpark, followed by the load.
It works for every `write_strategy` and writes the same table as `dim_customer.load(run_date)`.
Nothing is written until you run it.

## What the script looks like

Each step becomes a named query. For the table in [build a table in steps](steps.md):

```sql
MERGE INTO `gold`.`dim_customer` AS t
USING (
WITH loadx_input AS (
WITH customers_step AS (
SELECT c.customer_id, c.name, SUM(o.amount) AS spent, DATE '2026-01-02' AS snapshot_date
...
),
clean_names_step AS (
SELECT
  `customer_id`,
  trim(`name`) AS `name`,
...
```

SQL steps keep your text, with the parameters filled in. A step gets the name of its function if it
calls `spark.sql()` or is passed to `transform()`.

The checks and the write come after the steps. Copy the output into a SQL editor or save it as a `.sql`
file. It creates the table if it is missing. Arguments such as `run_date` are fixed in the script, so
generate one for each run.

## Preview the changes

`script.preview` is a read-only query that shows what the load would write:

```python
print(script.preview)
```

`_change_type` is `insert`, `update` or `delete`. With history, `upsert_flag` is `I` for a new version
and `U` for an existing one that gets closed. The target table must exist.

## Errors

Invalid data, such as null keys or an old snapshot, stops the script with a message that
starts with `loadx:`. The [common problems](../reference/common-problems.md) are the same.

## Steps that cannot become SQL

`generate_sql()` raises an error instead of guessing. Write such a step with `spark.sql()`, or save its
result as a table and read that:

- Python UDFs and pandas functions
- Rows made in Python with `createDataFrame()`, and files read by path
- Random numbers
- `rollup`, `cube` and `unpivot`
- On a dedicated cluster: functions that take a `lambda`, and options of `to_json()` and `from_json()`
- Commands such as `INSERT` or `CREATE TEMP VIEW`, and changes to Spark settings between steps. For SQL
  files that create temporary views, use [`run_sql_files()`](sql-files.md)
- Temporary views created outside the table's function
- Subqueries inside `expr()` or `filter()` text
- `sortWithinPartitions()`, and `dropDuplicates()` on some columns after a sort. Use `row_number()` to choose a row

It works on any compute: dedicated, shared and serverless. The finished script runs anywhere, including a
SQL warehouse.

## Only the SCD2 load

`generate_scd2_sql()` writes the load alone, for rows that are already in a table or view. It needs no
decorator and works on any compute:

```python
from loadx import generate_scd2_sql

script = generate_scd2_sql(
    source_table="staging.employee",
    target_table="gold.dim_employee",
    columns=spark.table("staging.employee").columns,
    business_keys="employee_id",
)
```

Use the same script for every load. The table matches what `load()` writes, including `row_hash`.

## Limits

- **The column list is fixed.** Generate the script again when the source columns change.
- **One late snapshot can slip through.** If the load before it changed nothing, the script
  cannot tell that the snapshot is late. `load()` can.
- **`max_delete_fraction`, `add_new_columns` and `full_history`** only work with `load()` and `preview()`. A table that uses them raises
  an error.
- **Types are not converted.** Columns must have the types of the target, with struct fields in
  the same order. Only the size of integers and the number of digits before the decimal point
  may differ. Cast other columns in a view and load from that.
- **Extra columns in a table with history** are left null for new rows instead of being rejected.
- **The function is run.** Do not write tables in it, as that would happen when the script is generated.
- **Spark settings.** Run the script with the settings it was generated with, such as the time zone, and
  in the same schema if a query names tables without one. Also
  keep the default `spark.sql.storeAssignmentPolicy`.
- **A change feed after snapshots.** The script holds the date of the last snapshot that `load()` wrote.
  Generate it again after loading another one.

Signatures and types are in the API reference of [`Table`](../api/declarative.md) and
[`generate_scd2_sql()`](../api/scd2/sql.md).
