# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "5"
# ///
# MAGIC %md
# MAGIC # Merge the rows yourself
# MAGIC `transform()` works out the same changes as `load()` but writes nothing. Use it when you want to
# MAGIC write the merge, or when the table is not a Delta table.
# MAGIC
# MAGIC Docs: [Merge rows yourself](https://kamathramu87.github.io/loadx/guides/transform/)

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
    "example_manual",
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

from loadx import SCD2Loader

loader = SCD2Loader(spark)


def employees(day, *rows):
    df = spark.createDataFrame(rows, "employee_id INT, department STRING")
    return df.selectExpr("*", f"DATE '{day}' AS snapshot_date")


# COMMAND ----------

# MAGIC %md
# MAGIC ## The first table
# MAGIC Without a target, the result is the complete table. `upsert_flag` is only for the merge.

# COMMAND ----------

day1 = employees("2024-01-01", (1, "Engineering"), (2, "Sales"))
first = loader.transform(day1, business_keys="employee_id")
first.drop("upsert_flag").write.format("delta").saveAsTable("example_manual")
display(spark.table("example_manual"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## The next changes
# MAGIC `U` closes a version and `I` adds one. Bob's row is unchanged, so it is not here.

# COMMAND ----------

day2 = employees("2024-01-02", (1, "Marketing"), (2, "Sales"), (3, "Finance"))
changes = loader.transform(
    day2, business_keys="employee_id", df_tgt=spark.table("example_manual")
)
check(
    changes.select("upsert_flag", "employee_id", "department", "active_flag"),
    [
        ("U", 1, "Engineering", False),
        ("I", 1, "Marketing", True),
        ("I", 3, "Finance", True),
    ],
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Your own merge
# MAGIC Match on the key and `valid_from`.

# COMMAND ----------

changes.createOrReplaceTempView("example_changes")
columns = ", ".join(spark.table("example_manual").columns)
spark.sql(f"""
    MERGE INTO example_manual AS t
    USING example_changes AS s
    ON t.employee_id = s.employee_id AND t.valid_from = s.valid_from
    WHEN MATCHED AND s.upsert_flag = 'U' THEN UPDATE SET
        valid_until = s.valid_until, active_flag = s.active_flag, delete_flag = s.delete_flag
    WHEN NOT MATCHED AND s.upsert_flag = 'I' THEN INSERT ({columns}) VALUES ({columns})
""")
check(
    spark.table("example_manual").selectExpr(
        "employee_id",
        "department",
        "date(valid_from)",
        "date(valid_until)",
        "active_flag",
    ),
    [
        (1, "Engineering", "2024-01-01", "2024-01-02", False),
        (1, "Marketing", "2024-01-02", "9999-12-31", True),
        (2, "Sales", "2024-01-01", "9999-12-31", True),
        (3, "Finance", "2024-01-02", "9999-12-31", True),
    ],
)
