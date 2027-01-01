# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "5"
# ///
# MAGIC %md
# MAGIC # A change feed with other operation codes
# MAGIC The codes of AWS DMS, Debezium and Delta work as they are. Describe any others with
# MAGIC `CDCOperations`. This example uses the codes of SQL Server.
# MAGIC
# MAGIC Docs: [Operation codes](https://kamathramu87.github.io/loadx/load/cdc/#operation-codes)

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
    "example_cdc_codes",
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

from loadx import CDCLoader, CDCOperations
from loadx.exceptions import DataValidationError

loader = CDCLoader(spark)
KEY = {
    "business_keys": "employee_id",
    "sequence_columns": ["changed_at", "log_position"],
}


def changes(*rows):
    return spark.createDataFrame(
        rows,
        "op STRING, employee_id INT, name STRING, department STRING, changed_at STRING, log_position INT",
    )


batch = changes(
    ("2", 1, "Alice", "Engineering", "2024-01-01", 1),
    ("2", 2, "Bob", "Sales", "2024-01-01", 2),
    ("3", 1, "Alice", "Engineering", "2024-01-02", 3),
    ("4", 1, "Alice", "Marketing", "2024-01-02", 4),
    ("1", 2, "Bob", "Sales", "2024-01-02", 5),
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Unknown codes are refused

# COMMAND ----------

refused(
    lambda: loader.load_scd1(batch, "example_cdc_codes", **KEY),
    "operation column",
    DataValidationError,
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Say what each code means

# COMMAND ----------

# 1 delete, 2 insert, 3 row before the update, 4 row after the update
sql_server = CDCOperations(upsert=("2", "4"), delete=("1",), ignore=("3",))

summary = loader.load_scd1(batch, "example_cdc_codes", operations=sql_server, **KEY)
check(summary.table.select("name", "department"), [("Alice", "Marketing")])
