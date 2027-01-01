# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "5"
# ///
# MAGIC %md
# MAGIC # Copy a Delta table with a stream
# MAGIC A stream remembers where it stopped, so each run applies only the changes since the last one.
# MAGIC
# MAGIC The progress is kept in a folder. By default the notebook makes a volume for it, which needs Unity
# MAGIC Catalog. To use another folder, set `checkpoint_folder`.
# MAGIC
# MAGIC Docs: [Stream from a table](https://kamathramu87.github.io/loadx/load/cdc/#stream-from-a-table)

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
    "example_stream_source",
    "example_stream_copy",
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

from uuid import uuid4

spark.sql("""
    CREATE TABLE example_stream_source (employee_id INT, department STRING)
    USING DELTA TBLPROPERTIES (delta.enableChangeDataFeed = true)
""")
spark.sql(
    "INSERT INTO example_stream_source VALUES (1, 'Engineering'), (2, 'Sales'), (3, 'Finance')"
)
spark.sql(
    "UPDATE example_stream_source SET department = 'Marketing' WHERE employee_id = 1"
)
spark.sql("DELETE FROM example_stream_source WHERE employee_id = 2")

dbutils.widgets.text("checkpoint_folder", "")
folder = dbutils.widgets.get("checkpoint_folder")
if not folder:
    spark.sql("CREATE VOLUME IF NOT EXISTS example_checkpoints")
    folder = f"/Volumes/{schema.replace('.', '/')}/example_checkpoints"
# A new folder each time, because this notebook starts with new tables.
# Your own job must keep the same folder.
checkpoint = f"{folder}/{uuid4().hex}"

# COMMAND ----------

target = f"{schema}.example_stream_copy"


def apply_changes(batch, batch_id):
    from loadx import CDCLoader

    CDCLoader(batch.sparkSession).load_scd1(
        batch,
        target,
        business_keys="employee_id",
        sequence_columns=["_commit_timestamp", "_commit_version"],
        operation_column="_change_type",
    )


def run_stream():
    (
        spark.readStream.option("readChangeFeed", "true")
        .table("example_stream_source")
        .writeStream.foreachBatch(apply_changes)
        .option("checkpointLocation", checkpoint)
        .trigger(availableNow=True)
        .start()
        .awaitTermination()
    )


# COMMAND ----------

# MAGIC %md
# MAGIC ## The first run copies the table

# COMMAND ----------

run_stream()
check(
    spark.table(target).select("employee_id", "department"),
    [(1, "Marketing"), (3, "Finance")],
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## The next run applies what changed since then

# COMMAND ----------

spark.sql("UPDATE example_stream_source SET department = 'Legal' WHERE employee_id = 3")
spark.sql("INSERT INTO example_stream_source VALUES (4, 'Support')")

run_stream()
check(
    spark.table(target).select("employee_id", "department"),
    [(1, "Marketing"), (3, "Legal"), (4, "Support")],
)
