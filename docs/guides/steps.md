# Build a table in steps

A complex transformation is easier to read and check in small steps. Write each step as a
function that returns a DataFrame, in SQL or PySpark. The function under `@loadx.table` joins
them, and its result goes to the loader.

```python
import loadx
import pyspark.sql.functions as f


# Step 1: SQL
def customers(run_date):
    return spark.sql(
        """
        SELECT c.customer_id, c.name, SUM(o.amount) AS spent, :run_date AS snapshot_date
        FROM silver.customers c
        LEFT JOIN silver.orders o
          ON o.customer_id = c.customer_id AND o.order_date <= :run_date
        GROUP BY c.customer_id, c.name
        """,
        args={"run_date": run_date},
    )


# Steps 2 and 3: PySpark
def clean_names(df):
    return df.withColumn("name", f.trim("name"))


def add_tier(df, gold_from):
    is_gold = f.col("spent") >= gold_from
    return df.withColumn("tier", f.when(is_gold, "gold").otherwise("standard"))


@loadx.table(
    name="gold.dim_customer",
    primary_key="customer_id",
    write_strategy="scd2",
)
def dim_customer(run_date):
    return (
        customers(run_date)
        .transform(clean_names)
        .transform(add_tier, gold_from=1000)
    )
```

`transform()` is part of PySpark. It passes the rows to your function, followed by any other
arguments.

If your steps are already in SQL files, [run the files](sql-files.md) instead.

## Check and load

| To | Call |
|---|---|
| See one step | `customers(run_date).show()` |
| See the final rows | `dim_customer(run_date).show()` |
| See what would change in the table | `dim_customer.preview(run_date).show()` |
| Write the table | `dim_customer.load(run_date)` |
| Get it all as SQL | [`print(dim_customer.generate_sql(run_date))`](generate-sql.md) |

## Use a step in SQL

Put a DataFrame into a query by name:

```python
spark.sql("SELECT * FROM {people} WHERE name IS NOT NULL", people=clean_names(rows))
```

Spark Connect 3.5 does not accept DataFrames there. Use a temporary view instead:

```python
clean_names(rows).createOrReplaceTempView("people")
spark.sql("SELECT * FROM people WHERE name IS NOT NULL")
```

## Save a slow step

Spark may run the steps several times in one load. Give a slow or shared step its own table,
and read that table in the later steps:

```python
@loadx.table(name="silver.customer_spend", write_strategy="overwrite")
def customer_spend(run_date):
    return customers(run_date)
```
