# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "5"
# ///
# MAGIC %md
# MAGIC # Run SQL files
# MAGIC Write a transformation as a list of SQL files. Each file is a `SELECT` that reads the files before
# MAGIC it by name, and loadx writes the result of the last one.
# MAGIC
# MAGIC In a project, the files sit next to the notebook and you pass paths such as `sql/01_paid.sql`.
# MAGIC This notebook writes them to a temporary folder first, so that it works on its own.
# MAGIC
# MAGIC Docs: [Run SQL files](https://kamathramu87.github.io/loadx/guides/sql-files/)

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
    "example_purchase",
    "example_customer_tier",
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

from pathlib import Path
from tempfile import mkdtemp

import loadx
from loadx.exceptions import ConfigurationError

spark.sql("""
    CREATE TABLE example_purchase USING DELTA AS
    SELECT * FROM VALUES
        (1, 900, 'paid', DATE '2024-01-01'), (2, 50, 'paid', DATE '2024-01-01'),
        (2, 5000, 'cancelled', DATE '2024-01-01'), (1, 200, 'paid', DATE '2024-01-02')
    AS t(customer_id, amount, status, order_date)
""")

folder = Path(mkdtemp())


def write_file(name, text):
    path = folder / name
    path.write_text(text)
    return path


files = [
    write_file(
        "01_paid_orders.sql",
        f"""
        SELECT customer_id, amount
        FROM {schema}.example_purchase
        WHERE status = 'paid' AND order_date <= :run_date
        """,
    ),
    # A file that creates a temporary view works too. It is read by the name of the view.
    write_file(
        "02_spend.sql",
        """
        CREATE OR REPLACE TEMP VIEW customer_spend AS
        SELECT customer_id, SUM(amount) AS spent
        FROM paid_orders
        GROUP BY customer_id
        """,
    ),
    write_file(
        "03_customer_tier.sql",
        """
        SELECT customer_id, IF(spent >= 1000, 'gold', 'standard') AS tier, :run_date AS snapshot_date
        FROM customer_spend
        """,
    ),
]

# COMMAND ----------

# MAGIC %md
# MAGIC ## Look at one step
# MAGIC Pass only the first files to see what they return.

# COMMAND ----------

args = {"run_date": date(2024, 1, 2)}
check(loadx.run_sql_files(spark, files[:2], args), [(1, 1100), (2, 50)])

# COMMAND ----------

# MAGIC %md
# MAGIC ## Load the result

# COMMAND ----------


@loadx.table(
    name="example_customer_tier",
    primary_key="customer_id",
    write_strategy="scd2",  # or any other strategy
)
def customer_tier(run_date):
    return loadx.run_sql_files(spark, files, args={"run_date": run_date})


customer_tier.load(date(2024, 1, 1))
summary = customer_tier.load(date(2024, 1, 2))
check(
    summary.table.select("customer_id", "tier", "active_flag"),
    [(1, "standard", False), (1, "gold", True), (2, "standard", True)],
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## A file with more than one statement is refused

# COMMAND ----------

two_statements = write_file("04_two_statements.sql", "SELECT 1 AS id; SELECT 2 AS id")
refused(
    lambda: loadx.run_sql_files(spark, [two_statements]),
    "more than one statement",
    ConfigurationError,
)
