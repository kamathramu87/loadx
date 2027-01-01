# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "5"
# ///
# MAGIC %md
# MAGIC # A key of several columns
# MAGIC A product has one price per country, so the key is `country` plus `product_id`. The date is in
# MAGIC `price_date`, which `date_column` tells loadx.
# MAGIC
# MAGIC Docs: [SCD2 options](https://kamathramu87.github.io/loadx/load/scd2/#options)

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
    "example_composite_key",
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

from loadx import SCD2Loader

loader = SCD2Loader(spark)


def prices(day, *rows):
    df = spark.createDataFrame(rows, "country STRING, product_id INT, price INT")
    return df.selectExpr("*", f"DATE '{day}' AS price_date")


# COMMAND ----------

for source in (
    prices("2024-01-01", ("NL", 1, 10), ("DE", 1, 9)),
    prices("2024-01-02", ("NL", 1, 12), ("DE", 1, 9)),
):
    summary = loader.load(
        source,
        "example_composite_key",
        business_keys=["country", "product_id"],
        date_column="price_date",
    )

check(
    summary.table.select("country", "product_id", "price", "active_flag"),
    [("DE", 1, 9, True), ("NL", 1, 10, False), ("NL", 1, 12, True)],
)
