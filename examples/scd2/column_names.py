# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "5"
# ///
# MAGIC %md
# MAGIC # Your own column names and end date
# MAGIC Match the names that your other tables use.
# MAGIC
# MAGIC Docs: [Rename the added columns](https://kamathramu87.github.io/loadx/load/scd2/#rename-the-added-columns)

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
    "example_column_names",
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

from datetime import datetime

from loadx import SCD2ColumnNames, SCD2Loader

loader = SCD2Loader(spark)


def employees(day, *rows):
    """A complete list of employees on one day."""
    df = spark.createDataFrame(rows, "employee_id INT, name STRING, department STRING")
    return df.selectExpr("*", f"DATE '{day}' AS snapshot_date")


# Alice changes department, and Bob is missing on day 2.
day1 = employees("2024-01-01", (1, "Alice", "Engineering"), (2, "Bob", "Sales"))
day2 = employees("2024-01-02", (1, "Alice", "Marketing"))

# COMMAND ----------

names = SCD2ColumnNames(
    valid_from="eff_start_date",
    valid_until="eff_end_date",
    active_flag="is_current",
    delete_flag="is_deleted",
)
for day in (day1, day2):
    summary = loader.load(
        day,
        "example_column_names",
        business_keys="employee_id",
        scd_columns=names,
        open_end_date=datetime(2099, 12, 31),  # None stores null instead
    )

check(
    summary.table.selectExpr(
        "name",
        "department",
        "date(eff_start_date)",
        "date(eff_end_date)",
        "is_current",
        "is_deleted",
    ),
    [
        ("Alice", "Engineering", "2024-01-01", "2024-01-02", False, False),
        ("Alice", "Marketing", "2024-01-02", "2099-12-31", True, False),
        ("Bob", "Sales", "2024-01-01", "2024-01-02", False, True),
    ],
)
