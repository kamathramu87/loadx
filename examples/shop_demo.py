# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "5"
# ///
# MAGIC %md
# MAGIC # One shop, five ways to load a table
# MAGIC An online shop sends us customers, products, orders, page views and shipments.
# MAGIC Each one needs a different kind of load. The shop and its people are made up.

# COMMAND ----------

# MAGIC %pip install --no-deps loadx==0.7.0

# COMMAND ----------

dbutils.library.restartPython()

# COMMAND ----------

dbutils.widgets.text("schema", "workspace.loadx_demo")
SCHEMA = dbutils.widgets.get("schema")
if not SCHEMA.split(".")[-1].startswith("loadx_demo"):
    raise ValueError("Use a schema of its own, with a name that starts with loadx_demo")
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {SCHEMA}")
spark.sql(f"USE {SCHEMA}")

# Every run starts fresh: it deletes these eight tables from the demo schema.
for table in [
    "orders", "customer_latest", "dim_customer", "dim_product", "page_views",
    "shipment", "customer_export", "dim_customer_daily",
]:
    spark.sql(f"DROP TABLE IF EXISTS {table}")

# COMMAND ----------

# MAGIC %md ## The data the shop sends

# COMMAND ----------

import json
from datetime import date, datetime

captured = {}  # what each step showed, for the video


def keep(name, df, *order):
    rows = df.orderBy(*order) if order else df
    captured[name] = {
        "columns": rows.columns,
        "rows": [[None if v is None else str(v) for v in row] for row in rows.collect()],
    }
    display(rows)


def keep_summary(name, s):
    captured[name] = {
        "inserted": s.rows_inserted,
        "updated": s.rows_updated,
        "deleted": s.rows_deleted,
    }
    print(s)


def customers(day, rows):
    df = spark.createDataFrame(rows, "customer_id INT, name STRING, city STRING")
    return df.selectExpr("*", f"DATE '{day}' AS snapshot_date")


monday = customers(
    "2026-06-01",
    [(1, "Priya", "Mumbai"), (2, "Tom", "London"), (3, "Mei", "Singapore")],
)
tuesday = customers(
    "2026-06-02",
    [(1, "Priya", "Bengaluru"), (2, "Tom", "London"), (3, "Mei", "Singapore"), (4, "Lena", "Berlin")],
)
wednesday = customers(
    "2026-06-03",
    [(1, "Priya", "Bengaluru"), (3, "Mei", "Singapore"), (4, "Lena", "Berlin")],
)

ORDER = "order_id INT, customer_id INT, order_date DATE, amount INT"
monday_orders = spark.createDataFrame(
    [(101, 1, date(2026, 6, 1), 120), (102, 2, date(2026, 6, 1), 80), (103, 3, date(2026, 6, 1), 50)], ORDER
)
tuesday_orders = spark.createDataFrame(
    [(104, 1, date(2026, 6, 2), 40), (105, 4, date(2026, 6, 2), 90)], ORDER
)

# COMMAND ----------

# MAGIC %md ## The problem: only the latest city is kept

# COMMAND ----------

from loadx import OverwriteLoader

orders = OverwriteLoader(spark)
orders.load(monday_orders, "orders")
orders.load(tuesday_orders, "orders", replace_where="order_date = '2026-06-02'")

customers_today = OverwriteLoader(spark)
customers_today.load(monday, "customer_latest")

BY_CITY = """
SELECT c.city, SUM(o.amount) AS sales
FROM orders o JOIN customer_latest c ON o.customer_id = c.customer_id
WHERE o.order_date = '2026-06-01'
GROUP BY c.city
"""
keep("report_monday", spark.sql(BY_CITY), "city")

# COMMAND ----------

# Tuesday's customers replace Monday's. The same report about Monday now changes.
customers_today.load(tuesday, "customer_latest")
keep("report_wrong", spark.sql(BY_CITY), "city")

# COMMAND ----------

# MAGIC %md ## The fix: keep history (SCD2)

# COMMAND ----------

from loadx import SCD2Loader

loader = SCD2Loader(spark)
HISTORY = ["customer_id", "name", "city", "valid_from", "valid_until", "active_flag", "delete_flag"]


def history():
    return spark.table("dim_customer").select(*HISTORY)


summary = loader.load(
    monday, "dim_customer", business_keys="customer_id", validity_type="date"
)
keep_summary("scd2_monday_summary", summary)
keep("scd2_monday", history(), "customer_id", "valid_from")

# COMMAND ----------

# Look before you load: nothing is written.
preview = loader.preview(
    tuesday, "dim_customer", business_keys="customer_id", validity_type="date"
)
keep(
    "scd2_preview",
    preview.select("_change_type", "customer_id", "name", "city", "valid_from", "valid_until"),
    "customer_id",
    "valid_from",
)

# COMMAND ----------

summary = loader.load(
    tuesday, "dim_customer", business_keys="customer_id", validity_type="date"
)
keep_summary("scd2_tuesday_summary", summary)
keep("scd2_tuesday", history(), "customer_id", "valid_from")

# COMMAND ----------

# Tom is not in Wednesday's full list, so Tom's row is closed.
summary = loader.load(
    wednesday, "dim_customer", business_keys="customer_id", validity_type="date"
)
keep_summary("scd2_wednesday_summary", summary)
keep("scd2_wednesday", history(), "customer_id", "valid_from")

# COMMAND ----------

# The report joins each order to the customer as they were on the day of the order.
keep(
    "report_right",
    spark.sql("""
    SELECT c.city, SUM(o.amount) AS sales
    FROM orders o JOIN dim_customer c
      ON o.customer_id = c.customer_id
     AND o.order_date >= c.valid_from AND o.order_date < c.valid_until
    WHERE o.order_date = '2026-06-01'
    GROUP BY c.city
    """),
    "city",
)

# COMMAND ----------

# MAGIC %md ## When something goes wrong

# COMMAND ----------

# The job runs twice: nothing changes.
summary = loader.load(
    wednesday, "dim_customer", business_keys="customer_id", validity_type="date"
)
keep_summary("rerun_summary", summary)

# COMMAND ----------

from loadx.exceptions import DataValidationError, OldDataExceptionError

# An old file arrives late: refused.
try:
    loader.load(tuesday, "dim_customer", business_keys="customer_id", validity_type="date")
except OldDataExceptionError as error:
    captured["late_error"] = f"{type(error).__name__}: {error}"
    print(captured["late_error"])

# COMMAND ----------

# The export broke off after one customer: refused, because most customers would be closed.
broken = customers("2026-06-04", [(1, "Priya", "Bengaluru")])
try:
    loader.load(
        broken,
        "dim_customer",
        business_keys="customer_id",
        validity_type="date",
        max_delete_fraction=0.1,
    )
except DataValidationError as error:
    captured["broken_error"] = f"{type(error).__name__}: {error}"
    print(captured["broken_error"])
keep("after_errors", history(), "customer_id", "valid_from")

# COMMAND ----------

# MAGIC %md ## The other tables of the shop

# COMMAND ----------

from loadx import SCD1Loader

# Products: only the latest price matters.
PRODUCT = "product_id INT, name STRING, price INT"
products = SCD1Loader(spark)
products.load(
    spark.createDataFrame([(1, "Coffee beans", 12), (2, "Mug", 8)], PRODUCT),
    "dim_product",
    business_keys="product_id",
)
keep("scd1_before", spark.table("dim_product"), "product_id")
summary = products.load(
    spark.createDataFrame([(1, "Coffee beans", 14), (3, "Grinder", 45)], PRODUCT),
    "dim_product",
    business_keys="product_id",
)
keep_summary("scd1_summary", summary)
keep("scd1_after", spark.table("dim_product"), "product_id")

# COMMAND ----------

# Orders: Tuesday is sent again with a correction. Only Tuesday is replaced.
keep("overwrite_before", spark.table("orders"), "order_id")
tuesday_corrected = spark.createDataFrame(
    [(104, 1, date(2026, 6, 2), 45), (105, 4, date(2026, 6, 2), 90), (106, 3, date(2026, 6, 2), 30)], ORDER
)
summary = orders.load(
    tuesday_corrected, "orders", replace_where="order_date = '2026-06-02'"
)
keep_summary("overwrite_summary", summary)
keep("overwrite_after", spark.table("orders"), "order_id")

# COMMAND ----------

from loadx import AppendLoader

# Page views: they never change, so just add them.
VIEW = "customer_id INT, page STRING, viewed_at TIMESTAMP"
views = AppendLoader(spark)
views.load(
    spark.createDataFrame([(1, "/coffee", datetime(2026, 6, 1, 9, 0)), (2, "/mugs", datetime(2026, 6, 1, 9, 5))], VIEW),
    "page_views",
)
keep("append_before", spark.table("page_views"), "viewed_at")
summary = views.load(
    spark.createDataFrame([(3, "/coffee", datetime(2026, 6, 2, 8, 30))], VIEW), "page_views"
)
keep_summary("append_summary", summary)
keep("append_after", spark.table("page_views"), "viewed_at")

# COMMAND ----------

from loadx import CDCLoader

# Shipments: the database sends what happened to each row.
CHANGE = "op STRING, shipment_id INT, status STRING, changed_at TIMESTAMP"
shipments = CDCLoader(spark)
first = spark.createDataFrame(
    [("I", 1, "packed", datetime(2026, 6, 1, 10, 0)), ("I", 2, "packed", datetime(2026, 6, 1, 10, 5))], CHANGE
)
shipments.load_scd1(first, "shipment", "shipment_id", "changed_at")
keep("cdc_before", spark.table("shipment"), "shipment_id")
changes = spark.createDataFrame(
    [
        ("U", 1, "delivered", datetime(2026, 6, 2, 15, 0)),
        ("D", 2, None, datetime(2026, 6, 2, 16, 0)),
        ("I", 3, "packed", datetime(2026, 6, 2, 17, 0)),
    ],
    CHANGE,
)
keep("cdc_changes", changes, "shipment_id")
summary = shipments.load_scd1(changes, "shipment", "shipment_id", "changed_at")
keep_summary("cdc_summary", summary)
keep("cdc_after", spark.table("shipment"), "shipment_id")

# COMMAND ----------

# MAGIC %md ## Put it in a daily job

# COMMAND ----------

import loadx

monday.unionByName(tuesday).unionByName(wednesday).write.saveAsTable("customer_export")


@loadx.table(
    name="dim_customer_daily",
    primary_key="customer_id",
    write_strategy="scd2",
    validity_type="date",
)
def dim_customer(day):
    return spark.table("customer_export").where(f"snapshot_date = '{day}'")


for day in ["2026-06-01", "2026-06-02", "2026-06-03"]:
    dim_customer.load(day)

daily = spark.table("dim_customer_daily").select(*HISTORY)
assert daily.exceptAll(history()).isEmpty() and history().exceptAll(daily).isEmpty()
keep("daily", daily, "customer_id", "valid_from")

# COMMAND ----------

# The same load as plain SQL, for a team without Python.
sql = str(dim_customer.generate_sql("2026-06-03"))
captured["sql"] = sql
print(sql)

# COMMAND ----------

from importlib.metadata import version

captured["about"] = {"loadx": version("loadx"), "spark": spark.version, "schema": SCHEMA}
dbutils.notebook.exit(json.dumps(captured))
