# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "5"
# ///
# MAGIC %md
# MAGIC # Declare a table with `@loadx.table`
# MAGIC The table's name, key and strategy sit next to the function that returns its rows. The same two
# MAGIC batches are loaded here with each strategy, so you can compare the results.
# MAGIC
# MAGIC Docs: [Declare a table](https://kamathramu87.github.io/loadx/load/declare/)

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
    "example_declared_scd2",
    "example_declared_scd1",
    "example_declared_overwrite",
    "example_declared_append",
    "example_declared_cdc_scd1",
    "example_declared_cdc_scd2",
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

import loadx
from loadx.exceptions import ConfigurationError


def batch(day, *rows):
    df = spark.createDataFrame(rows, "op STRING, id INT, city STRING")
    return df.selectExpr("*", f"DATE '{day}' AS snapshot_date")


first = batch("2024-01-01", ("I", 1, "Mumbai"), ("I", 2, "London"))
second = batch("2024-01-02", ("U", 1, "Bengaluru"), ("I", 3, "Berlin"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## One table
# MAGIC In a real job, the function reads your source and takes no argument, or a date.

# COMMAND ----------


@loadx.table(
    name="example_declared_scd1",
    primary_key="id",
    write_strategy="scd1",
)
def latest_city(rows):
    return rows


latest_city.load(first)
summary = latest_city.load(second)
print(summary)
check(
    summary.table.select("id", "city"), [(1, "Bengaluru"), (2, "London"), (3, "Berlin")]
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## The other strategies

# COMMAND ----------

key = {"primary_key": "id"}
feed = {**key, "sequence_columns": "snapshot_date"}
strategies = {
    "scd2": {**key, "non_copy_fields": ["op"]},
    "overwrite": {},
    "append": {},
    "cdc_scd1": feed,
    "cdc_scd2": feed,
}
cities = {}
for strategy, options in strategies.items():

    @loadx.table(
        name=f"example_declared_{strategy}", write_strategy=strategy, **options
    )
    def declared(rows):
        return rows

    declared.load(first)
    table = declared.load(second).table
    cities[strategy] = sorted(
        (row.id, row.city) for row in table.select("id", "city").collect()
    )

display(
    spark.createDataFrame(
        [(strategy, str(rows)) for strategy, rows in cities.items()],
        "write_strategy STRING, rows STRING",
    )
)

# COMMAND ----------

every_row = [(1, "Bengaluru"), (1, "Mumbai"), (2, "London"), (3, "Berlin")]
assert cities == {
    "scd2": every_row,
    "overwrite": [(1, "Bengaluru"), (3, "Berlin")],
    "append": every_row,
    "cdc_scd1": [(1, "Bengaluru"), (2, "London"), (3, "Berlin")],
    "cdc_scd2": every_row,
}

# COMMAND ----------

# MAGIC %md
# MAGIC ## A mistake shows up before any data is read

# COMMAND ----------

refused(
    lambda: loadx.table(name="example_wrong", primary_key="id", write_strategy="scd3"),
    "scd3",
    ConfigurationError,
)
