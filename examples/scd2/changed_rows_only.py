# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "5"
# ///
# MAGIC %md
# MAGIC # The source holds only new and changed rows
# MAGIC Set `source_type=SourceType.INCREMENTAL`. A missing row is then left alone instead of being closed,
# MAGIC and the table has no `delete_flag`.
# MAGIC
# MAGIC Docs: [Partial snapshots](https://kamathramu87.github.io/loadx/load/scd2/#partial-snapshots)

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
    "example_changed_rows",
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

from loadx import SCD2Loader, SourceType

loader = SCD2Loader(spark)


def employees(day, *rows):
    """A complete list of employees on one day."""
    df = spark.createDataFrame(rows, "employee_id INT, name STRING, department STRING")
    return df.selectExpr("*", f"DATE '{day}' AS snapshot_date")


# Alice changes department, and Bob is missing on day 2.
day1 = employees("2024-01-01", (1, "Alice", "Engineering"), (2, "Bob", "Sales"))
day2 = employees("2024-01-02", (1, "Alice", "Marketing"))

# COMMAND ----------

for day in (day1, day2):
    summary = loader.load(
        day,
        "example_changed_rows",
        business_keys="employee_id",
        source_type=SourceType.INCREMENTAL,
    )

assert "delete_flag" not in summary.table.columns
check(
    summary.table.select("name", "department", "active_flag"),
    [
        ("Alice", "Engineering", False),
        ("Alice", "Marketing", True),
        ("Bob", "Sales", True),
    ],
)
