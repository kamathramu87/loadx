# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "5"
# ///
# MAGIC %md
# MAGIC # Start from a snapshot, continue with changes
# MAGIC `SCD2Loader` loads the first complete snapshot. `CDCLoader.load_scd2()` then continues the same table.
# MAGIC
# MAGIC Docs: [Continue an existing table](https://kamathramu87.github.io/loadx/load/cdc/#continue-an-existing-table)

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
    "example_cdc_continue",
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

from loadx import CDCLoader, SCD2Loader

snapshot = spark.createDataFrame(
    [(1, "Alice", "Engineering", "2024-01-01"), (2, "Bob", "Sales", "2024-01-01")],
    "employee_id INT, name STRING, department STRING, changed_at STRING",
)
changes = spark.createDataFrame(
    [
        ("U", 1, "Alice", "Marketing", "2024-01-02"),
        ("D", 2, None, None, "2024-01-02"),
        ("U", 1, "Alice", "Legal", "2024-01-03"),
        ("I", 3, "Carol", "Finance", "2024-01-03"),
    ],
    "op STRING, employee_id INT, name STRING, department STRING, changed_at STRING",
)


def history(table):
    return spark.table(table).selectExpr(
        "name",
        "department",
        "date(valid_from)",
        "date(valid_until)",
        "active_flag",
        "delete_flag",
    )


# COMMAND ----------

# The date column must have the same name in both loads.
SCD2Loader(spark).load(
    snapshot,
    "example_cdc_continue",
    business_keys="employee_id",
    date_column="changed_at",
)
CDCLoader(spark).load_scd2(
    changes,
    "example_cdc_continue",
    business_keys="employee_id",
    sequence_columns="changed_at",
)
check(
    history("example_cdc_continue"),
    [
        ("Alice", "Engineering", "2024-01-01", "2024-01-02", False, False),
        ("Alice", "Marketing", "2024-01-02", "2024-01-03", False, False),
        ("Alice", "Legal", "2024-01-03", "9999-12-31", True, False),
        ("Bob", "Sales", "2024-01-01", "2024-01-02", False, True),
        ("Carol", "Finance", "2024-01-03", "9999-12-31", True, False),
    ],
)
