# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "5"
# ///
# MAGIC %md
# MAGIC # Add older snapshots to a table that exists
# MAGIC A normal load refuses a snapshot older than the last one. With `full_history=True` and every
# MAGIC snapshot, the table is built again in one write. This also adds a late snapshot or corrects an
# MAGIC old one.
# MAGIC
# MAGIC This needs loadx 0.8.0.
# MAGIC
# MAGIC Docs: [Rebuild a table](https://kamathramu87.github.io/loadx/guides/history-load/#rebuild-a-table)

# COMMAND ----------

# MAGIC %pip install --no-deps --quiet "loadx>=0.8.0"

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
    "example_all_snapshots",
    "example_rebuilt",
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
from loadx.exceptions import DataValidationError, OldDataExceptionError

loader = SCD2Loader(spark)

spark.sql("""
    CREATE TABLE example_all_snapshots USING DELTA AS
    SELECT * FROM VALUES
        (1, 'Alice', 'Engineering', DATE '2024-01-01'),
        (2, 'Bob',   'Sales',       DATE '2024-01-01'),
        (1, 'Alice', 'Marketing',   DATE '2024-01-02'),
        (2, 'Bob',   'Sales',       DATE '2024-01-02'),
        (1, 'Alice', 'Marketing',   DATE '2024-01-03'),
        (3, 'Carol', 'Finance',     DATE '2024-01-03')
    AS t(employee_id, name, department, snapshot_date)
""")
snapshots = spark.table("example_all_snapshots")


def history():
    return spark.table("example_rebuilt").selectExpr(
        "name", "department", "date(valid_from)", "date(valid_until)", "active_flag"
    )


# COMMAND ----------

# MAGIC %md
# MAGIC ## The table starts on 3 January, and older snapshots are refused

# COMMAND ----------

newest = snapshots.filter("snapshot_date = '2024-01-03'")
older = snapshots.filter("snapshot_date < '2024-01-03'")

loader.load(newest, "example_rebuilt", business_keys="employee_id")
refused(
    lambda: loader.load(older, "example_rebuilt", business_keys="employee_id"),
    "older than target data",
    OldDataExceptionError,
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Rebuild it from every snapshot

# COMMAND ----------

complete = [
    ("Alice", "Engineering", "2024-01-01", "2024-01-02", False),
    ("Alice", "Marketing", "2024-01-02", "9999-12-31", True),
    ("Bob", "Sales", "2024-01-01", "2024-01-03", False),
    ("Carol", "Finance", "2024-01-03", "9999-12-31", True),
]
loader.load(
    snapshots, "example_rebuilt", business_keys="employee_id", full_history=True
)
check(history(), complete)

# COMMAND ----------

# MAGIC %md
# MAGIC ## A rebuild cannot lose history by accident
# MAGIC Only the newest snapshot is passed, so the older versions would be lost.

# COMMAND ----------

refused(
    lambda: loader.load(
        newest, "example_rebuilt", business_keys="employee_id", full_history=True
    ),
    "older versions would be lost",
    DataValidationError,
)
check(history(), complete)
