# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "5"
# ///
# MAGIC %md
# MAGIC # Dates instead of timestamps, with or without overlap
# MAGIC `validity_type` sets the type of `valid_from` and `valid_until`. `validity_end` says if a version
# MAGIC ends on the day the next one starts, or one day earlier.
# MAGIC
# MAGIC Docs: [Dates, timestamps and overlap](https://kamathramu87.github.io/loadx/load/scd2/#dates-timestamps-and-overlap)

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
    "example_dates_exclusive",
    "example_dates_inclusive",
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


def employees(day, *rows):
    """A complete list of employees on one day."""
    df = spark.createDataFrame(rows, "employee_id INT, name STRING, department STRING")
    return df.selectExpr("*", f"DATE '{day}' AS snapshot_date")


# Alice changes department, and Bob is missing on day 2.
day1 = employees("2024-01-01", (1, "Alice", "Engineering"), (2, "Bob", "Sales"))
day2 = employees("2024-01-02", (1, "Alice", "Marketing"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Exclusive, the default: a version ends when the next one starts

# COMMAND ----------

for day in (day1, day2):
    summary = loader.load(
        day,
        "example_dates_exclusive",
        business_keys="employee_id",
        validity_type="date",
    )

check(
    summary.table.filter("name = 'Alice'").select(
        "department", "valid_from", "valid_until"
    ),
    [
        ("Engineering", "2024-01-01", "2024-01-02"),
        ("Marketing", "2024-01-02", "9999-12-31"),
    ],
)

# COMMAND ----------

check(
    spark.sql("""
        SELECT name, department FROM example_dates_exclusive
        WHERE valid_from <= '2024-01-02' AND valid_until > '2024-01-02'
    """),
    [("Alice", "Marketing")],
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Inclusive: no overlap, so you can use `BETWEEN`

# COMMAND ----------

for day in (day1, day2):
    summary = loader.load(
        day,
        "example_dates_inclusive",
        business_keys="employee_id",
        validity_type="date",
        validity_end="inclusive",
    )

check(
    summary.table.filter("name = 'Alice'").select(
        "department", "valid_from", "valid_until"
    ),
    [
        ("Engineering", "2024-01-01", "2024-01-01"),
        ("Marketing", "2024-01-02", "9999-12-31"),
    ],
)

# COMMAND ----------

check(
    spark.sql("""
        SELECT name, department FROM example_dates_inclusive
        WHERE '2024-01-02' BETWEEN valid_from AND valid_until
    """),
    [("Alice", "Marketing")],
)
