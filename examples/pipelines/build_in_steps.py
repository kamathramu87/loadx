# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "5"
# ///
# MAGIC %md
# MAGIC # Build a table in steps
# MAGIC Write each step of a transformation as a function that returns a DataFrame, in SQL or PySpark. The
# MAGIC function under `@loadx.table` joins them. This is a good start for your own daily job.
# MAGIC
# MAGIC Docs: [Build a table in steps](https://kamathramu87.github.io/loadx/guides/steps/)

# COMMAND ----------

# MAGIC %pip install --no-deps --quiet "loadx>=0.7.0"

# COMMAND ----------

dbutils.library.restartPython()

# COMMAND ----------

from datetime import date

# Set the schema in the box at the top of the notebook. It is created if it is missing.
dbutils.widgets.text("schema", "workspace.loadx_examples")
schema = dbutils.widgets.get("schema")
if not spark.catalog.databaseExists(schema):
    spark.sql(f"CREATE SCHEMA {schema}")
spark.sql(f"USE {schema}")

# Start fresh: drop the tables that an earlier run of this notebook made.
for table in [
    "example_customer",
    "example_sale",
    "example_dim_customer",
]:
    spark.sql(f"DROP TABLE IF EXISTS {table}")


def check(df, expected):
    """Show the rows, and stop if they are not the expected ones. Dates compare as text."""
    display(df)
    actual = [
        tuple(str(v) if isinstance(v, date) else v for v in row) for row in df.collect()
    ]
    assert sorted(actual, key=repr) == sorted(expected, key=repr), actual


# COMMAND ----------

import pyspark.sql.functions as f

import loadx

spark.sql("""
    CREATE TABLE example_customer USING DELTA AS
    SELECT * FROM VALUES (1, ' Priya '), (2, 'Tom') AS t(customer_id, name)
""")
spark.sql("""
    CREATE TABLE example_sale USING DELTA AS
    SELECT * FROM VALUES
        (1, 900, DATE '2024-01-01'), (2, 50, DATE '2024-01-01'), (1, 200, DATE '2024-01-02')
    AS t(customer_id, amount, order_date)
""")

# COMMAND ----------


# Step 1, in SQL
def customers(run_date):
    return spark.sql(
        """
        SELECT c.customer_id, c.name, SUM(s.amount) AS spent, :run_date AS snapshot_date
        FROM example_customer c
        JOIN example_sale s ON s.customer_id = c.customer_id AND s.order_date <= :run_date
        GROUP BY c.customer_id, c.name
        """,
        args={"run_date": run_date},
    )


# Steps 2 and 3, in PySpark
def clean_names(df):
    return df.withColumn("name", f.trim("name"))


def add_tier(df, gold_from):
    is_gold = f.col("spent") >= gold_from
    return df.withColumn("tier", f.when(is_gold, "gold").otherwise("standard"))


@loadx.table(
    name="example_dim_customer",
    primary_key="customer_id",
    write_strategy="scd2",
)
def dim_customer(run_date):
    return (
        customers(run_date).transform(clean_names).transform(add_tier, gold_from=1000)
    )


# COMMAND ----------

# MAGIC %md
# MAGIC ## Look at the rows
# MAGIC Calling the function writes nothing.

# COMMAND ----------

check(
    dim_customer(date(2024, 1, 1)).select("name", "spent", "tier"),
    [("Priya", 900, "standard"), ("Tom", 50, "standard")],
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Load a day, then preview the next one
# MAGIC The arguments of `load()` and `preview()` go to the function.

# COMMAND ----------

dim_customer.load(date(2024, 1, 1))

preview = dim_customer.preview(date(2024, 1, 2))
check(
    preview.select("_change_type", "name", "tier"),
    [("update", "Priya", "standard"), ("insert", "Priya", "gold")],
)

# COMMAND ----------

summary = dim_customer.load(date(2024, 1, 2))
print(summary)
check(
    summary.table.select("name", "tier", "active_flag"),
    [("Priya", "standard", False), ("Priya", "gold", True), ("Tom", "standard", True)],
)
