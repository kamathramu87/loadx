# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "5"
# ///
# MAGIC %md
# MAGIC # Keep only the latest values
# MAGIC `SCD1Loader` keeps one row per key. Changed rows are updated, new keys are added, and keys missing
# MAGIC from the source stay.
# MAGIC
# MAGIC Docs: [Update in place](https://kamathramu87.github.io/loadx/load/scd1/)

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
    "example_product",
]:
    spark.sql(f"DROP TABLE IF EXISTS {table}")


def check(df, expected):
    """Show the rows, and stop if they are not the expected ones. Dates compare as text."""
    display(df)
    actual = [
        tuple(str(v) if isinstance(v, date) else v for v in row) for row in df.collect()
    ]
    assert sorted(actual, key=repr) == sorted(expected, key=repr), actual


def refused(action, text, error_type=Exception):
    """Run a load that must be refused, and print why."""
    try:
        action()
    except error_type as error:
        assert text in str(error), error
        print(f"{type(error).__name__}: {error}")
    else:
        raise AssertionError("This load should have been refused")


# COMMAND ----------

from loadx import SCD1Loader
from loadx.exceptions import DataValidationError

loader = SCD1Loader(spark)


def products(*rows):
    return spark.createDataFrame(rows, "product_id INT, name STRING, price INT")


# COMMAND ----------

# MAGIC %md
# MAGIC ## First load

# COMMAND ----------

loader.load(
    products((1, "Coffee beans", 12), (2, "Mug", 8)),
    "example_product",
    business_keys="product_id",
)
check(spark.table("example_product"), [(1, "Coffee beans", 12), (2, "Mug", 8)])

# COMMAND ----------

# MAGIC %md
# MAGIC ## One change and one new product
# MAGIC Look at the changes first. The mug is not in the source, and stays in the table.

# COMMAND ----------

changes = products((1, "Coffee beans", 14), (3, "Grinder", 45))

preview = loader.preview(changes, "example_product", business_keys="product_id")
check(
    preview.select("_change_type", "name", "price"),
    [("update", "Coffee beans", 14), ("insert", "Grinder", 45)],
)

# COMMAND ----------

summary = loader.load(changes, "example_product", business_keys="product_id")
print(summary)
assert (summary.rows_inserted, summary.rows_updated) == (1, 1)

latest = [(1, "Coffee beans", 14), (2, "Mug", 8), (3, "Grinder", 45)]
check(spark.table("example_product"), latest)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Run it again: nothing changes

# COMMAND ----------

summary = loader.load(changes, "example_product", business_keys="product_id")
assert (summary.rows_inserted, summary.rows_updated) == (0, 0)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Two different rows for one key are refused

# COMMAND ----------

refused(
    lambda: loader.load(
        products((1, "Coffee beans", 15), (1, "Coffee beans", 16)),
        "example_product",
        business_keys="product_id",
    ),
    "different rows for the same business key",
    DataValidationError,
)
check(spark.table("example_product"), latest)
