# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "5"
# ///
# MAGIC %md
# MAGIC # The extract broke off halfway
# MAGIC Every missing row would be closed as deleted. `max_delete_fraction` stops such a load before it
# MAGIC writes anything.
# MAGIC
# MAGIC Docs: [Guard against incomplete snapshots](https://kamathramu87.github.io/loadx/load/scd2/#guard-against-incomplete-snapshots)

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
    "example_incomplete",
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

from loadx import SCD2Loader
from loadx.exceptions import DataValidationError

loader = SCD2Loader(spark)


def employees(day, *rows):
    """A complete list of employees on one day."""
    df = spark.createDataFrame(rows, "employee_id INT, name STRING, department STRING")
    return df.selectExpr("*", f"DATE '{day}' AS snapshot_date")


# Alice changes department, and Bob is missing on day 2.
day1 = employees("2024-01-01", (1, "Alice", "Engineering"), (2, "Bob", "Sales"))
day2 = employees("2024-01-02", (1, "Alice", "Marketing"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Half of the employees are missing, and only 10% may disappear

# COMMAND ----------

loader.load(day1, "example_incomplete", business_keys="employee_id")
refused(
    lambda: loader.load(
        day2, "example_incomplete", business_keys="employee_id", max_delete_fraction=0.1
    ),
    "max_delete_fraction",
    DataValidationError,
)
check(
    spark.table("example_incomplete").select("name", "department", "active_flag"),
    [("Alice", "Engineering", True), ("Bob", "Sales", True)],
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## If the deletions are real, allow more for one load

# COMMAND ----------

summary = loader.load(
    day2, "example_incomplete", business_keys="employee_id", max_delete_fraction=0.5
)
check(
    summary.table.select("name", "department", "active_flag"),
    [
        ("Alice", "Engineering", False),
        ("Alice", "Marketing", True),
        ("Bob", "Sales", False),
    ],
)
