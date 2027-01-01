# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "5"
# ///
# MAGIC %md
# MAGIC # Load all past snapshots at once
# MAGIC One table holds every old snapshot, with a date on each row. `full_history=True` turns it into a
# MAGIC table with history in one call, without a loop over the dates.
# MAGIC
# MAGIC This needs loadx 0.8.0.
# MAGIC
# MAGIC Docs: [Load past snapshots](https://kamathramu87.github.io/loadx/guides/history-load/)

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
    "example_archive",
    "example_from_archive",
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

spark.sql("""
    CREATE TABLE example_archive USING DELTA AS
    SELECT * FROM VALUES
        (1, 'Alice', 'Engineering', DATE '2024-01-01'),
        (2, 'Bob',   'Sales',       DATE '2024-01-01'),
        (1, 'Alice', 'Marketing',   DATE '2024-01-02'),
        (2, 'Bob',   'Sales',       DATE '2024-01-02'),
        (1, 'Alice', 'Marketing',   DATE '2024-01-03'),
        (3, 'Carol', 'Finance',     DATE '2024-01-03')
    AS t(employee_id, name, department, snapshot_date)
""")
snapshots = spark.table("example_archive")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Build the table

# COMMAND ----------

summary = loader.load(
    snapshots, "example_from_archive", business_keys="employee_id", full_history=True
)
check(
    summary.table.selectExpr(
        "name", "department", "date(valid_from)", "date(valid_until)", "active_flag"
    ),
    [
        ("Alice", "Engineering", "2024-01-01", "2024-01-02", False),
        ("Alice", "Marketing", "2024-01-02", "9999-12-31", True),
        ("Bob", "Sales", "2024-01-01", "2024-01-03", False),
        ("Carol", "Finance", "2024-01-03", "9999-12-31", True),
    ],
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Continue with daily loads, without `full_history`

# COMMAND ----------

day4 = spark.sql("""
    SELECT 1 AS employee_id, 'Alice' AS name, 'Legal' AS department, DATE '2024-01-04' AS snapshot_date
    UNION ALL SELECT 3, 'Carol', 'Finance', DATE '2024-01-04'
""")
summary = loader.load(day4, "example_from_archive", business_keys="employee_id")
check(
    summary.table.filter("active_flag").select("name", "department"),
    [("Alice", "Legal"), ("Carol", "Finance")],
)
