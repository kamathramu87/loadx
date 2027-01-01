# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "5"
# ///
# MAGIC %md
# MAGIC # Append events
# MAGIC `AppendLoader` adds rows and leaves the existing ones alone. Use it for events that never change.
# MAGIC
# MAGIC Docs: [Append](https://kamathramu87.github.io/loadx/load/append/)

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
    "example_event",
    "example_event_by_day",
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

from loadx import AppendLoader, OverwriteLoader

loader = AppendLoader(spark)


def events(*rows):
    return spark.createDataFrame(rows, "name STRING, event STRING, day STRING")


monday = events(("Alice", "login", "2024-01-01"), ("Bob", "login", "2024-01-01"))
tuesday = events(("Alice", "purchase", "2024-01-02"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Add rows

# COMMAND ----------

loader.load(monday, "example_event")
summary = loader.load(tuesday, "example_event")
print(summary)
assert summary.rows_inserted == 1

both_days = [
    ("Alice", "login", "2024-01-01"),
    ("Bob", "login", "2024-01-01"),
    ("Alice", "purchase", "2024-01-02"),
]
check(spark.table("example_event"), both_days)

# COMMAND ----------

# MAGIC %md
# MAGIC ## An empty source is fine

# COMMAND ----------

loader.load(tuesday.limit(0), "example_event")
check(spark.table("example_event"), both_days)

# COMMAND ----------

# MAGIC %md
# MAGIC ## The same rows again are stored twice
# MAGIC Append has no key, so it cannot see that these rows are already there.

# COMMAND ----------

loader.load(tuesday, "example_event")
check(spark.table("example_event"), [*both_days, ("Alice", "purchase", "2024-01-02")])

# COMMAND ----------

# MAGIC %md
# MAGIC ## If a job may run twice, replace the day instead

# COMMAND ----------

by_day = OverwriteLoader(spark)
for rows, day in (
    (monday, "2024-01-01"),
    (tuesday, "2024-01-02"),
    (tuesday, "2024-01-02"),
):
    by_day.load(rows, "example_event_by_day", replace_where=f"day = '{day}'")

check(spark.table("example_event_by_day"), both_days)
