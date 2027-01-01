# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "5"
# ///
# MAGIC %md
# MAGIC # Replace one day of a table
# MAGIC With `replace_where`, only the rows that match a condition are replaced. Running the same load
# MAGIC twice gives the same table, so this is a safe choice for a daily job.
# MAGIC
# MAGIC Docs: [Replace one slice](https://kamathramu87.github.io/loadx/load/overwrite/#replace-one-slice)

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
    "example_order",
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
from loadx.exceptions import DataValidationError

loader = OverwriteLoader(spark)


def orders(*rows):
    return spark.createDataFrame(
        rows, "order_id INT, order_date STRING, amount INT"
    ).selectExpr("order_id", "date(order_date) AS order_date", "amount")


loader.load(
    orders((1, "2024-01-01", 120), (2, "2024-01-02", 40), (3, "2024-01-02", 90)),
    "example_order",
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2 January is sent again with a correction
# MAGIC Look at the changes first. 1 January stays as it is.

# COMMAND ----------

corrected = orders((2, "2024-01-02", 45), (4, "2024-01-02", 30))
one_day = "order_date = '2024-01-02'"

preview = loader.preview(corrected, "example_order", replace_where=one_day)
check(
    preview.select("_change_type", "order_id", "amount"),
    [("delete", 2, 40), ("delete", 3, 90), ("insert", 2, 45), ("insert", 4, 30)],
)

# COMMAND ----------

# Twice, like a job that is run again
for _ in range(2):
    summary = loader.load(corrected, "example_order", replace_where=one_day)
print(summary)

after = [(1, "2024-01-01", 120), (2, "2024-01-02", 45), (4, "2024-01-02", 30)]
check(spark.table("example_order"), after)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Rows of another day are refused

# COMMAND ----------

refused(
    lambda: loader.load(
        orders((5, "2024-01-03", 10)), "example_order", replace_where=one_day
    ),
    "replace_where",
    DataValidationError,
)
check(spark.table("example_order"), after)
