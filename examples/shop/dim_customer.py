# Databricks notebook source
# MAGIC %pip install --no-deps loadx==0.7.0

# COMMAND ----------

from datetime import date

import loadx

dbutils.widgets.text("run_date", "")
run_date = date.fromisoformat(dbutils.widgets.get("run_date"))

FILES = ["sql/01_paid_orders.sql", "sql/02_customer_spend.sql", "sql/03_customer.sql"]


@loadx.table(
    name="loadx_demo.dim_customer",
    primary_key="customer_id",
    write_strategy="scd2",
    validity_type="date",
)
def dim_customer(run_date):
    return loadx.run_sql_files(spark, FILES, args={"run_date": run_date})


# COMMAND ----------

summary = dim_customer.load(run_date)
print(summary)

# COMMAND ----------

dbutils.notebook.exit(f"{summary.rows_inserted},{summary.rows_updated},{summary.rows_deleted}")
