# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "5"
# ///
# MAGIC %md
# MAGIC # What happens with bad data
# MAGIC loadx checks the source before it writes. Each load below is refused, and the table stays the same.
# MAGIC
# MAGIC Docs: [Common problems](https://kamathramu87.github.io/loadx/reference/common-problems/)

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
    "example_checked",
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
from loadx.exceptions import (
    ConfigurationError,
    DataValidationError,
    EmptyDataExceptionError,
    OldDataExceptionError,
)

loader = SCD2Loader(spark)


def staff(*rows):
    return spark.createDataFrame(
        rows, "employee_id INT, department STRING, salary DOUBLE, snapshot_date STRING"
    )


def load(source, **options):
    return loader.load(
        source, "example_checked", business_keys="employee_id", **options
    )


whole_salary = "CAST(salary AS INT) AS salary"
load(
    staff(
        (1, "Engineering", 100.0, "2024-01-01"), (2, "Sales", 90.0, "2024-01-01")
    ).selectExpr("employee_id", "department", whole_salary, "snapshot_date")
)
load(
    staff(
        (1, "Marketing", 100.0, "2024-01-05"), (2, "Sales", 90.0, "2024-01-05")
    ).selectExpr("employee_id", "department", whole_salary, "snapshot_date")
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Dates

# COMMAND ----------

# A snapshot older than the last load
refused(
    lambda: load(staff((1, "Legal", 100.0, "2024-01-03"))),
    "older than target data",
    OldDataExceptionError,
)

# COMMAND ----------

# Different rows for a date that is already loaded
refused(
    lambda: load(
        staff((1, "Legal", 100.0, "2024-01-05"), (2, "Sales", 90.0, "2024-01-05"))
    ),
    "already loaded with different rows",
    DataValidationError,
)

# COMMAND ----------

# A date that Spark cannot read
refused(
    lambda: load(staff((1, "Legal", 100.0, "31/01/2024"))),
    "cannot be parsed",
    DataValidationError,
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Keys

# COMMAND ----------

# No key
refused(
    lambda: load(staff((None, "Legal", 100.0, "2024-01-06"))),
    "null value in business keys",
    DataValidationError,
)

# COMMAND ----------

# Two different rows for one key on one day
refused(
    lambda: load(
        staff((1, "Legal", 100.0, "2024-01-06"), (1, "Sales", 100.0, "2024-01-06"))
    ),
    "conflicting rows",
    DataValidationError,
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Columns and values

# COMMAND ----------

# The salary column holds whole numbers, so 100.5 does not fit
refused(
    lambda: load(staff((1, "Marketing", 100.5, "2024-01-06"))),
    "do not fit",
    DataValidationError,
)

# COMMAND ----------

# A source column with the name of a column that loadx adds
refused(
    lambda: load(
        staff((1, "Legal", 100.0, "2024-01-06")).selectExpr("*", "1 AS valid_from")
    ),
    "reserved",
    DataValidationError,
)

# COMMAND ----------

# A wrong option
refused(
    lambda: load(staff((1, "Legal", 100.0, "2024-01-06")), validity_type="month"),
    "validity_type",
    ConfigurationError,
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## No rows

# COMMAND ----------

refused(
    lambda: load(staff((1, "Legal", 100.0, "2024-01-06")).limit(0)),
    "Empty dataframe",
    EmptyDataExceptionError,
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## The table is still the same

# COMMAND ----------

check(
    spark.table("example_checked").select(
        "employee_id", "department", "salary", "active_flag"
    ),
    [
        (1, "Engineering", 100, False),
        (1, "Marketing", 100, True),
        (2, "Sales", 90, True),
    ],
)
