# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "5"
# ///
# MAGIC %md
# MAGIC # Add new columns
# MAGIC The source gets a new column. By default the load stops. With `add_new_columns=True`, every loader
# MAGIC adds the column to the table, and existing rows get nulls.
# MAGIC
# MAGIC Docs: [Add new columns](https://kamathramu87.github.io/loadx/guides/new-columns/)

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
    "example_columns_scd2",
    "example_columns_scd2_ignored",
    "example_columns_scd1",
    "example_columns_overwrite",
    "example_columns_append",
    "example_columns_cdc",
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

from loadx import AppendLoader, CDCLoader, OverwriteLoader, SCD1Loader, SCD2Loader
from loadx.exceptions import DataValidationError

before = spark.sql(
    "SELECT 1 AS id, 'Alice' AS name, DATE '2024-01-01' AS snapshot_date"
)
after = spark.sql("""
    SELECT 1 AS id, 'Alice' AS name, DATE '2024-01-02' AS snapshot_date, 'Pune' AS city
""")

# COMMAND ----------

# MAGIC %md
# MAGIC ## By default, a new column stops the load

# COMMAND ----------

scd2 = SCD2Loader(spark)
scd2.load(before, "example_columns_scd2", business_keys="id")
refused(
    lambda: scd2.load(after, "example_columns_scd2", business_keys="id"),
    "city",
    DataValidationError,
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## SCD2: the key gets a new version

# COMMAND ----------

summary = scd2.load(
    after, "example_columns_scd2", business_keys="id", add_new_columns=True
)
check(
    summary.table.select("name", "city", "active_flag"),
    [("Alice", None, False), ("Alice", "Pune", True)],
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## SCD2 without new versions
# MAGIC List the column in `ignore_columns`. It is filled in when another change starts a version.

# COMMAND ----------

scd2.load(before, "example_columns_scd2_ignored", business_keys="id")
summary = scd2.load(
    after,
    "example_columns_scd2_ignored",
    business_keys="id",
    add_new_columns=True,
    ignore_columns=["city"],
)
check(summary.table.select("name", "city", "active_flag"), [("Alice", None, True)])

# COMMAND ----------

# MAGIC %md
# MAGIC ## SCD1

# COMMAND ----------

scd1 = SCD1Loader(spark)
scd1.load(before, "example_columns_scd1", business_keys="id")
summary = scd1.load(
    after, "example_columns_scd1", business_keys="id", add_new_columns=True
)
check(summary.table.select("name", "city"), [("Alice", "Pune")])

# COMMAND ----------

# MAGIC %md
# MAGIC ## Overwrite and append

# COMMAND ----------

overwrite = OverwriteLoader(spark)
overwrite.load(before, "example_columns_overwrite")
summary = overwrite.load(after, "example_columns_overwrite", add_new_columns=True)
check(summary.table.select("name", "city"), [("Alice", "Pune")])

# COMMAND ----------

append = AppendLoader(spark)
append.load(before, "example_columns_append")
summary = append.load(after, "example_columns_append", add_new_columns=True)
check(summary.table.select("name", "city"), [("Alice", None), ("Alice", "Pune")])

# COMMAND ----------

# MAGIC %md
# MAGIC ## Change feed

# COMMAND ----------

cdc = CDCLoader(spark)
feed = {"business_keys": "id", "sequence_columns": "snapshot_date"}
cdc.load_scd1(before.selectExpr("'I' AS op", "*"), "example_columns_cdc", **feed)
summary = cdc.load_scd1(
    after.selectExpr("'U' AS op", "*"),
    "example_columns_cdc",
    add_new_columns=True,
    **feed,
)
check(summary.table.select("name", "city"), [("Alice", "Pune")])
