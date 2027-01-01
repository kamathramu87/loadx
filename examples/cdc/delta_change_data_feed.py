# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "5"
# ///
# MAGIC %md
# MAGIC # Copy a Delta table with its change data feed
# MAGIC Delta can record every change to a table. loadx applies those records to another table.
# MAGIC
# MAGIC Docs: [Change feed](https://kamathramu87.github.io/loadx/load/cdc/)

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
    "example_feed_source",
    "example_feed_latest",
    "example_feed_history",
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

from loadx import CDCLoader

spark.sql("""
    CREATE TABLE example_feed_source (employee_id INT, department STRING)
    USING DELTA TBLPROPERTIES (delta.enableChangeDataFeed = true)
""")
spark.sql(
    "INSERT INTO example_feed_source VALUES (1, 'Engineering'), (2, 'Sales'), (3, 'Finance')"
)
spark.sql(
    "UPDATE example_feed_source SET department = 'Marketing' WHERE employee_id = 1"
)
spark.sql("DELETE FROM example_feed_source WHERE employee_id = 2")

feed = (
    spark.read.option("readChangeFeed", "true")
    .option("startingVersion", 0)
    .table("example_feed_source")
)
display(feed)

# COMMAND ----------

FEED = {
    "business_keys": "employee_id",
    "sequence_columns": ["_commit_timestamp", "_commit_version"],
    "operation_column": "_change_type",
}
loader = CDCLoader(spark)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Latest values

# COMMAND ----------

latest = loader.load_scd1(feed, "example_feed_latest", **FEED).table
check(latest.select("employee_id", "department"), [(1, "Marketing"), (3, "Finance")])

# COMMAND ----------

# MAGIC %md
# MAGIC ## Full history

# COMMAND ----------

history = loader.load_scd2(feed, "example_feed_history", **FEED).table
check(
    history.select("employee_id", "department", "active_flag", "delete_flag"),
    [
        (1, "Engineering", False, False),
        (1, "Marketing", True, False),
        (2, "Sales", False, True),
        (3, "Finance", True, False),
    ],
)
