# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "5"
# ///
# MAGIC %md
# MAGIC # Keep history from daily snapshots
# MAGIC `SCD2Loader` keeps every version of a row. Alice changes department, Bob leaves and comes back,
# MAGIC and Carol joins.
# MAGIC
# MAGIC Docs: [Keep history](https://kamathramu87.github.io/loadx/load/scd2/)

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
    "example_employee",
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


def history():
    return spark.sql("""
        SELECT name, department, date(valid_from) AS valid_from, date(valid_until) AS valid_until,
               active_flag, delete_flag
        FROM example_employee ORDER BY name, valid_from
    """)


# COMMAND ----------

# MAGIC %md
# MAGIC ## Day 1: the first load creates the table

# COMMAND ----------

day1 = employees("2024-01-01", (1, "Alice", "Engineering"), (2, "Bob", "Sales"))

print(loader.load(day1, "example_employee", business_keys="employee_id"))
check(
    history(),
    [
        ("Alice", "Engineering", "2024-01-01", "9999-12-31", True, False),
        ("Bob", "Sales", "2024-01-01", "9999-12-31", True, False),
    ],
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Day 2: look at the changes first
# MAGIC `preview()` takes the same arguments as `load()` and writes nothing.

# COMMAND ----------

day2 = employees("2024-01-02", (1, "Alice", "Marketing"), (3, "Carol", "Finance"))

preview = loader.preview(day2, "example_employee", business_keys="employee_id")
check(
    preview.select("_change_type", "name", "department", "active_flag"),
    [
        ("update", "Alice", "Engineering", False),
        ("insert", "Alice", "Marketing", True),
        ("update", "Bob", "Sales", False),
        ("insert", "Carol", "Finance", True),
    ],
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Day 2: load them
# MAGIC Alice gets a second version. Bob is missing from the list, so Bob's row is closed as deleted.

# COMMAND ----------

summary = loader.load(day2, "example_employee", business_keys="employee_id")
print(summary)
assert (summary.rows_inserted, summary.rows_updated) == (2, 2)

after_day2 = [
    ("Alice", "Engineering", "2024-01-01", "2024-01-02", False, False),
    ("Alice", "Marketing", "2024-01-02", "9999-12-31", True, False),
    ("Bob", "Sales", "2024-01-01", "2024-01-02", False, True),
    ("Carol", "Finance", "2024-01-02", "9999-12-31", True, False),
]
check(history(), after_day2)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Run day 2 again: nothing changes

# COMMAND ----------

summary = loader.load(day2, "example_employee", business_keys="employee_id")
assert (summary.rows_inserted, summary.rows_updated) == (0, 0)
check(history(), after_day2)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Day 3: Bob comes back

# COMMAND ----------

day3 = employees(
    "2024-01-03",
    (1, "Alice", "Marketing"),
    (2, "Bob", "Sales"),
    (3, "Carol", "Finance"),
)
loader.load(day3, "example_employee", business_keys="employee_id")
check(
    history(), [*after_day2, ("Bob", "Sales", "2024-01-03", "9999-12-31", True, False)]
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Query the table

# COMMAND ----------

# Employees now
check(
    spark.sql("SELECT name, department FROM example_employee WHERE active_flag"),
    [("Alice", "Marketing"), ("Bob", "Sales"), ("Carol", "Finance")],
)

# COMMAND ----------

# Employees on 1 January
check(
    spark.sql("""
        SELECT name, department FROM example_employee
        WHERE valid_from <= '2024-01-01' AND valid_until > '2024-01-01'
    """),
    [("Alice", "Engineering"), ("Bob", "Sales")],
)
