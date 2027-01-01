# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "5"
# ///
# MAGIC %md
# MAGIC # Write a load as SQL
# MAGIC loadx can write a whole load as a Spark SQL script. Anyone can read it and run it without Python,
# MAGIC for example in a SQL warehouse.
# MAGIC
# MAGIC Docs: [Generate SQL](https://kamathramu87.github.io/loadx/guides/generate-sql/)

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
    "example_staff",
    "example_sql_loaded",
    "example_sql_script",
    "example_sql_only",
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

import pyspark.sql.functions as f

import loadx
from loadx import generate_scd2_sql

spark.sql("""
    CREATE TABLE example_staff USING DELTA AS
    SELECT * FROM VALUES
        (1, ' Alice ', 'Engineering', DATE '2024-01-01'), (2, 'Bob', 'Sales', DATE '2024-01-01'),
        (1, ' Alice ', 'Marketing', DATE '2024-01-02'), (3, 'Carol', 'Finance', DATE '2024-01-02')
    AS t(employee_id, name, department, snapshot_date)
""")


def clean_names(df):
    return df.withColumn("name", f.trim("name"))


def declare(table):
    @loadx.table(
        name=f"{schema}.{table}", primary_key="employee_id", write_strategy="scd2"
    )
    def staff(run_date):
        rows = spark.sql(
            f"SELECT * FROM {schema}.example_staff WHERE snapshot_date = :run_date",
            args={"run_date": run_date},
        )
        return rows.transform(clean_names)

    return staff


# COMMAND ----------

# MAGIC %md
# MAGIC ## The whole pipeline as SQL
# MAGIC Copy the output into the SQL editor to run it there. Nothing is written until you do.

# COMMAND ----------

staff = declare("example_sql_script")
script = staff.generate_sql(date(2024, 1, 1))
print(script)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Run the script here

# COMMAND ----------

for statement in script.statements:
    spark.sql(statement)

check(
    spark.table("example_sql_script").select("name", "department", "active_flag"),
    [("Alice", "Engineering", True), ("Bob", "Sales", True)],
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Preview the next day
# MAGIC `script.preview` is a query that only reads. `U` closes a version and `I` adds one.

# COMMAND ----------

script = staff.generate_sql(date(2024, 1, 2))
check(
    spark.sql(script.preview).select("upsert_flag", "name", "department"),
    [
        ("U", "Alice", "Engineering"),
        ("I", "Alice", "Marketing"),
        ("U", "Bob", "Sales"),
        ("I", "Carol", "Finance"),
    ],
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## The script and `load()` write the same table
# MAGIC Only `insert_date` differs, because it is the time of the load.

# COMMAND ----------

for statement in script.statements:
    spark.sql(statement)

loaded = declare("example_sql_loaded")
loaded.load(date(2024, 1, 1))
loaded.load(date(2024, 1, 2))

from_script = spark.table("example_sql_script").drop("insert_date")
from_load = spark.table("example_sql_loaded").drop("insert_date")
display(from_script)
assert from_script.exceptAll(from_load).isEmpty()
assert from_load.exceptAll(from_script).isEmpty()

# COMMAND ----------

# MAGIC %md
# MAGIC ## Only the load, without `@loadx.table`
# MAGIC `generate_scd2_sql()` loads rows that are already in a table or view.

# COMMAND ----------

script = generate_scd2_sql(
    source_table=f"{schema}.example_staff",
    target_table=f"{schema}.example_sql_only",
    columns=spark.table("example_staff").columns,
    business_keys="employee_id",
)
for statement in script.statements:
    spark.sql(statement)

check(
    spark.table("example_sql_only").filter("active_flag").select("department"),
    [("Marketing",), ("Finance",)],
)
