# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "5"
# ///
# MAGIC %md
# MAGIC # Replace a whole table
# MAGIC Use `OverwriteLoader` for a small table that always arrives complete.
# MAGIC
# MAGIC Docs: [Overwrite](https://kamathramu87.github.io/loadx/load/overwrite/)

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
    "example_country",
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

from loadx import OverwriteLoader
from loadx.exceptions import EmptyDataExceptionError

loader = OverwriteLoader(spark)


def countries(*rows):
    return spark.createDataFrame(rows, "code STRING, name STRING")


# COMMAND ----------

loader.load(countries(("NL", "Holland"), ("DE", "Germany")), "example_country")
loader.load(countries(("NL", "Netherlands"), ("IN", "India")), "example_country")

latest = [("IN", "India"), ("NL", "Netherlands")]
check(spark.table("example_country"), latest)

# COMMAND ----------

# MAGIC %md
# MAGIC ## An empty source never clears the table

# COMMAND ----------

refused(
    lambda: loader.load(countries(("NL", "Netherlands")).limit(0), "example_country"),
    "Empty dataframe",
    EmptyDataExceptionError,
)
check(spark.table("example_country"), latest)
