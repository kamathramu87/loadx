# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "5"
# ///
# MAGIC %md
# MAGIC # A column that changes on every run
# MAGIC `updated_at` is stored, but a change in it does not create a version. `batch_id` is not stored at all.
# MAGIC
# MAGIC Docs: [Ignore a column](https://kamathramu87.github.io/loadx/load/scd2/#ignore-a-column)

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
    "example_ignore_columns",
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


def products(day, price, batch_id):
    return spark.createDataFrame(
        [(1, "Mug", price, f"{day} 08:00", batch_id)],
        "product_id INT, name STRING, price INT, updated_at STRING, batch_id INT",
    ).selectExpr("*", f"DATE '{day}' AS snapshot_date")


def load(source):
    return loader.load(
        source,
        "example_ignore_columns",
        business_keys="product_id",
        ignore_columns=["updated_at"],
        non_copy_fields=["batch_id"],
    )


# COMMAND ----------

# MAGIC %md
# MAGIC ## Only `updated_at` and `batch_id` change: still one version

# COMMAND ----------

load(products("2024-01-01", 8, 1))
summary = load(products("2024-01-02", 8, 2))

assert "batch_id" not in summary.table.columns
check(
    summary.table.select("name", "price", "updated_at", "active_flag"),
    [("Mug", 8, "2024-01-01 08:00", True)],
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## The price changes: a second version

# COMMAND ----------

summary = load(products("2024-01-03", 9, 3))
check(
    summary.table.select("name", "price", "updated_at", "active_flag"),
    [("Mug", 8, "2024-01-01 08:00", False), ("Mug", 9, "2024-01-03 08:00", True)],
)
