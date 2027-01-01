# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "5"
# ///
# MAGIC %md
# MAGIC # Apply a change feed and keep the latest values
# MAGIC The source lists what happened to each row: one insert, update or delete at a time.
# MAGIC `CDCLoader.load_scd1()` applies them, and removes deleted rows.
# MAGIC
# MAGIC Docs: [Change feed](https://kamathramu87.github.io/loadx/load/cdc/)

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
    "example_cdc_latest",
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

from loadx import CDCLoader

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


batch1 = changes(
    ("I", 1, "Alice", "Engineering", "2024-01-01", 101),
    ("I", 2, "Bob", "Sales", "2024-01-01", 102),
)
# Alice changes twice. The rows can be in any order.
batch2 = changes(
    ("U", 1, "Alice", "Legal", "2024-01-03", 105),
    ("U", 1, "Alice", "Marketing", "2024-01-02", 103),
    ("D", 2, None, None, "2024-01-02", 104),
    ("I", 3, "Carol", "Finance", "2024-01-03", 106),
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Load the first batch, then preview the second

# COMMAND ----------

loader.load_scd1(batch1, "example_cdc_latest", **KEY)

preview = loader.preview_scd1(batch2, "example_cdc_latest", **KEY)
check(
    preview.select("_change_type", "name", "department"),
    [
        ("update", "Alice", "Legal"),
        ("delete", "Bob", "Sales"),
        ("insert", "Carol", "Finance"),
    ],
)

# COMMAND ----------

summary = loader.load_scd1(batch2, "example_cdc_latest", **KEY)
print(summary)
assert (summary.rows_inserted, summary.rows_updated, summary.rows_deleted) == (1, 1, 1)

latest = [("Alice", "Legal"), ("Carol", "Finance")]
check(summary.table.select("name", "department"), latest)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Repeated and late changes are skipped

# COMMAND ----------

late = changes(("U", 1, "Alice", "Support", "2024-01-02", 100))
for batch in (batch2, late):
    summary = loader.load_scd1(batch, "example_cdc_latest", **KEY)
check(summary.table.select("name", "department"), latest)
