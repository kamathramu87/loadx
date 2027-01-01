# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "5"
# ///
# MAGIC %md
# MAGIC # Run every example
# MAGIC Runs the other notebooks, three at a time, and shows which ones passed. They write small tables
# MAGIC with names that start with `example_` to the schema below.
# MAGIC
# MAGIC To look at one scenario, open its notebook and choose **Run all** there.

# COMMAND ----------

from concurrent.futures import ThreadPoolExecutor
from time import monotonic

dbutils.widgets.text("schema", "workspace.loadx_examples")
schema = dbutils.widgets.get("schema")
if not spark.catalog.databaseExists(schema):
    spark.sql(f"CREATE SCHEMA {schema}")

notebooks = [
    "append/events",
    "cdc/delta_change_data_feed",
    "cdc/delta_stream",
    "cdc/full_history",
    "cdc/latest_values",
    "cdc/operation_codes",
    "cdc/start_from_snapshot",
    "overwrite/one_day",
    "overwrite/whole_table",
    "pipelines/build_in_steps",
    "pipelines/every_strategy",
    "pipelines/generate_sql",
    "pipelines/sql_files",
    "problems/bad_data",
    "problems/new_columns",
    "scd1/several_days_at_once",
    "scd1/update_in_place",
    "scd2/changed_rows_only",
    "scd2/column_names",
    "scd2/composite_key",
    "scd2/daily_snapshots",
    "scd2/ignore_columns",
    "scd2/incomplete_extract",
    "scd2/latest_version",
    "scd2/merge_yourself",
    "scd2/past_snapshots",
    "scd2/rebuild_history",
    "scd2/validity_dates",
]

# COMMAND ----------


def run(notebook):
    started = monotonic()
    try:
        dbutils.notebook.run(f"./{notebook}", 1800, {"schema": schema})
    except Exception as error:  # keep going, to report every problem
        result, problem = "FAILED", str(error)[:2000] or "No message"
    else:
        result, problem = "PASSED", ""
    return notebook, result, round(monotonic() - started), problem


with ThreadPoolExecutor(3) as pool:
    results = list(pool.map(run, notebooks))

display(
    spark.createDataFrame(
        results, "notebook STRING, result STRING, seconds INT, error STRING"
    )
)

# COMMAND ----------

failed = [f"{notebook}: {error[:300]}" for notebook, _, _, error in results if error]
assert not failed, "These notebooks failed:\n" + "\n".join(failed)
