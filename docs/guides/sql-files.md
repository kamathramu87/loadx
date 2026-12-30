# Run SQL files

Use `run_sql_files()` to write a transformation as a list of SQL files. Each file is a `SELECT` that
reads the files before it by name, and loadx writes the result.

!!! note "Not in version 0.6.0"

    `run_sql_files()` comes with the next release.

```sql
-- sql/01_paid_orders.sql
SELECT customer_id, amount
FROM silver.orders
WHERE order_date <= :run_date
```

```sql
-- sql/02_customer_spend.sql
SELECT customer_id, SUM(amount) AS spent
FROM paid_orders
GROUP BY customer_id
```

```sql
-- sql/03_customer.sql
SELECT
  customer_id,
  IF(spent >= 1000, 'gold', 'standard') AS tier,
  :run_date AS snapshot_date
FROM customer_spend
```

List the files in the function of the table:

```python
from datetime import date

import loadx

FILES = ["sql/01_paid_orders.sql", "sql/02_customer_spend.sql", "sql/03_customer.sql"]


@loadx.table(
    name="gold.dim_customer",
    primary_key="customer_id",
    write_strategy="scd2",  # or any other strategy
)
def dim_customer(run_date):
    return loadx.run_sql_files(spark, FILES, args={"run_date": run_date})


dim_customer.load(date(2026, 1, 31))
```

The rows of the last file go into the table. [Preview](../load/index.md#preview-a-load) and
[generated SQL](generate-sql.md) work as for any other table.

## Rules

- **Order:** files run in the order of the list, and can only read the files before them.
- **Names:** a file is read by its name, without a number in front: `paid_orders` for
  `01_paid_orders.sql`. Use letters, digits and underscores.
- **Content:** each file has one query, such as `SELECT` or `WITH ... SELECT`.
- **Not allowed:** other statements, such as `SET`, `INSERT` or `MERGE`, more than one statement in a
  file, and two files with the same name. The error names the file.
- **Parameters:** every file can use the values in `args`, such as `:run_date`.
- **Paths:** relative paths start at the working directory. In a Databricks notebook, that is the
  notebook's folder.
- **Source tables:** write them with their schema, such as `silver.orders`. A name without one can also
  match a temporary view that is still in the session.

loadx joins the files into one query, with a `WITH` step for each. Nothing is left in the session, so
tables cannot read each other's steps.

## Files that create temporary views

Files that start with `CREATE TEMP VIEW` or `CREATE OR REPLACE TEMP VIEW` work as they are:

```sql
CREATE OR REPLACE TEMP VIEW paid_orders AS
SELECT customer_id, amount FROM silver.orders
```

loadx takes the name from that line instead of the file, and does not create the view. You can mix both
kinds of files.

## Look at a step

Pass only the first files to see what they return:

```python
args = {"run_date": date(2026, 1, 31)}
loadx.run_sql_files(spark, FILES[:2], args).show()
```

## If a file fails

- A file that breaks a rule stops the run before any query starts:
  `Configuration error: sql/02_customer_spend.sql has more than one statement. ...`
- When Spark finds a mistake in the SQL, its line number counts from the start of the joined query. A
  note at the end of the error gives the file and its own line.
- `AMBIGUOUS_ALIAS_IN_NESTED_CTE` is explained under
  [common problems](../reference/common-problems.md#spark-and-tables).

## Slow steps

Spark does not store the result of a step. If one is slow, or several tables need it,
[give it its own table](steps.md#save-a-slow-step).

## Move an existing flow

1. If the last file writes the table with `INSERT` or `MERGE`, keep only its query.
2. Replace dates that your scheduler fills in as text with a parameter such as `:run_date`.
3. Compare the rows of `dim_customer(run_date)` with those of the old flow.
4. Load a new table first, and switch over when it is right.
