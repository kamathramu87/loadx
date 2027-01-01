# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "5"
# ///
# MAGIC %md
# MAGIC # Keep the latest values from several days
# MAGIC The source holds more than one row per key. With `date_column`, the newest row of each key wins.
# MAGIC
# MAGIC Docs: [Load several snapshots at once](https://kamathramu87.github.io/loadx/load/scd1/#load-several-snapshots-at-once)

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
    "example_product_latest",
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

from loadx import SCD1Loader

loader = SCD1Loader(spark)


def load(*rows):
    prices = spark.createDataFrame(
        rows, "product_id INT, price INT, day STRING"
    ).selectExpr("product_id", "price", "date(day) AS day")
    return loader.load(
        prices, "example_product_latest", business_keys="product_id", date_column="day"
    )


# COMMAND ----------

# MAGIC %md
# MAGIC ## Two days in one load

# COMMAND ----------

summary = load((1, 12, "2024-01-01"), (1, 14, "2024-01-02"), (2, 8, "2024-01-01"))
check(summary.table, [(1, 14, "2024-01-02"), (2, 8, "2024-01-01")])

# COMMAND ----------

# MAGIC %md
# MAGIC ## A late row is skipped, and a newer one is applied

# COMMAND ----------

summary = load((1, 99, "2023-12-31"), (2, 9, "2024-01-03"))
check(summary.table, [(1, 14, "2024-01-02"), (2, 9, "2024-01-03")])

# COMMAND ----------

# MAGIC %md
# MAGIC ## Correct a day by sending it again

# COMMAND ----------

summary = load((2, 10, "2024-01-03"))
check(summary.table, [(1, 14, "2024-01-02"), (2, 10, "2024-01-03")])
