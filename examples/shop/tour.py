# Databricks notebook source
# MAGIC %md
# MAGIC # A tour of loadx
# MAGIC Runs every load in the loadx video and returns what each one showed.
# MAGIC The tables go in a schema of their own, `loadx_demo`. Each run drops and creates them again,
# MAGIC so don't keep your own data in that schema. The shop and its people are made up.

# COMMAND ----------

# MAGIC %pip install --no-deps loadx==0.7.0

# COMMAND ----------

dbutils.library.restartPython()

# COMMAND ----------

import json
from datetime import date, datetime

spark.sql("CREATE SCHEMA IF NOT EXISTS loadx_demo")

# Every run starts fresh: it deletes these tables from the loadx_demo schema.
for name in [
    "raw_customers", "raw_orders", "dim_customer", "customer_default", "customer_custom",
    "customer_history", "customer_partial", "product", "orders", "page_views", "shipment",
]:
    spark.sql(f"DROP TABLE IF EXISTS loadx_demo.{name}")

captured = {}


def keep(name, df, *order):
    rows = df.orderBy(*order) if order else df
    captured[name] = {
        "columns": rows.columns,
        "rows": [[None if v is None else str(v) for v in row] for row in rows.collect()],
    }
    display(rows)


def keep_summary(name, s):
    captured[name] = [s.rows_inserted, s.rows_updated, s.rows_deleted]
    print(s)


def keep_error(name, action):
    try:
        action()
    except Exception as error:
        captured[name] = f"{type(error).__name__}: {error}"
        print(captured[name])
    else:
        raise AssertionError(f"{name} should have failed")


def customers(day, rows):
    df = spark.createDataFrame(rows, "customer_id INT, name STRING, city STRING")
    return df.selectExpr("*", f"TIMESTAMP '{day} 05:00:00' AS updated_at", f"DATE '{day}' AS snapshot_date")


day1 = customers("2026-06-01", [(1, "Priya", "Mumbai"), (2, "Tom", "London"), (3, "Mei", "Singapore")])
day2 = customers("2026-06-02", [(1, "Priya", "Bengaluru"), (2, "Tom", "London"), (3, "Mei", "Singapore")])
day3 = customers("2026-06-03", [(1, "Priya", "Bengaluru"), (3, "Mei", "Singapore"), (4, "Lena", "Berlin")])

# COMMAND ----------

# MAGIC %md ## The first loads, with the defaults

# COMMAND ----------

from loadx import SCD2Loader

loader = SCD2Loader(spark)
TABLE = "loadx_demo.customer_default"
SHOW = ["customer_id", "name", "city", "valid_from", "valid_until", "active_flag", "delete_flag"]
plain1, plain2, plain3 = (day.drop("updated_at") for day in (day1, day2, day3))

summary = loader.load(plain1, TABLE, business_keys="customer_id")
keep_summary("first_summary", summary)
keep("first", summary.table.select(SHOW), "customer_id", "valid_from")

# COMMAND ----------

keep(
    "preview",
    loader.preview(plain2, TABLE, business_keys="customer_id").select(
        "_change_type", "customer_id", "name", "city", "valid_from", "valid_until"
    ),
    "customer_id",
    "valid_from",
)

# COMMAND ----------

summary = loader.load(plain2, TABLE, business_keys="customer_id")
keep_summary("second_summary", summary)
keep("second", summary.table.select(SHOW), "customer_id", "valid_from")

# COMMAND ----------

# MAGIC %md ## Your own column names, dates and rules

# COMMAND ----------

options = {
    "business_keys": "customer_id",
    "ignore_columns": ["updated_at"],
    "scd_columns": {"valid_from": "start_date", "valid_until": "end_date", "active_flag": "is_current"},
    "validity_type": "date",
    "validity_end": "inclusive",
    "open_end_date": None,
}
for day in (day1, day2):
    summary = loader.load(day, "loadx_demo.customer_custom", **options)
keep_summary("custom_summary", summary)
keep(
    "custom",
    summary.table.select("customer_id", "name", "city", "start_date", "end_date", "is_current"),
    "customer_id",
    "start_date",
)

# COMMAND ----------

# MAGIC %md ## Three snapshots in one call

# COMMAND ----------

archive = plain1.unionByName(plain2).unionByName(plain3)
summary = loader.load(archive, "loadx_demo.customer_history", business_keys="customer_id")
keep_summary("history_summary", summary)
keep("history", summary.table.select(SHOW), "customer_id", "valid_from")

# The same versions as one load for each day.
loader.load(plain3, TABLE, business_keys="customer_id")
one_by_one = spark.table(TABLE).select(SHOW)
at_once = summary.table.select(SHOW)
assert one_by_one.exceptAll(at_once).isEmpty() and at_once.exceptAll(one_by_one).isEmpty()

# COMMAND ----------

# MAGIC %md ## Only the changed rows, and a new column

# COMMAND ----------

from loadx import SourceType

PARTIAL = "loadx_demo.customer_partial"
incremental = {"business_keys": "customer_id", "source_type": SourceType.INCREMENTAL}
loader.load(plain1, PARTIAL, **incremental)
only_priya = plain2.where("customer_id = 1")
summary = loader.load(only_priya, PARTIAL, **incremental)
keep_summary("partial_summary", summary)
keep("partial", summary.table.select(SHOW[:-1]), "customer_id", "valid_from")

# COMMAND ----------

with_email = plain3.where("customer_id = 4").selectExpr("*", "'lena@example.com' AS email")
keep_error("new_column_error", lambda: loader.load(with_email, PARTIAL, **incremental))
summary = loader.load(with_email, PARTIAL, add_new_columns=True, **incremental)
keep("new_column", summary.table.select("customer_id", "name", "city", "email", "valid_from"), "customer_id", "valid_from")

# COMMAND ----------

# MAGIC %md ## What a load refuses

# COMMAND ----------

summary = loader.load(plain3, TABLE, business_keys="customer_id")
keep_summary("rerun_summary", summary)

keep_error("late_error", lambda: loader.load(plain2, TABLE, business_keys="customer_id"))

broken = customers("2026-06-04", [(1, "Priya", "Bengaluru")]).drop("updated_at")
keep_error(
    "broken_error",
    lambda: loader.load(broken, TABLE, business_keys="customer_id", max_delete_fraction=0.1),
)

twice = customers("2026-06-04", [(1, "Priya", "Bengaluru"), (1, "Priya", "Delhi")]).drop("updated_at")
keep_error("conflict_error", lambda: loader.load(twice, TABLE, business_keys="customer_id"))

# COMMAND ----------

# MAGIC %md ## The other loaders

# COMMAND ----------

from loadx import AppendLoader, CDCLoader, OverwriteLoader, SCD1Loader

PRODUCT = "product_id INT, name STRING, price INT"
products = SCD1Loader(spark)
products.load(
    spark.createDataFrame([(1, "Coffee beans", 12), (2, "Mug", 8)], PRODUCT), "loadx_demo.product", "product_id"
)
keep("scd1_before", spark.table("loadx_demo.product"), "product_id")
summary = products.load(
    spark.createDataFrame([(1, "Coffee beans", 14), (3, "Grinder", 45)], PRODUCT), "loadx_demo.product", "product_id"
)
keep_summary("scd1_summary", summary)
keep("scd1_after", summary.table, "product_id")

# COMMAND ----------

ORDER = "order_id INT, order_date DATE, amount INT"
orders = OverwriteLoader(spark)
orders.load(
    spark.createDataFrame(
        [(101, date(2026, 6, 1), 120), (102, date(2026, 6, 1), 80), (103, date(2026, 6, 2), 40)], ORDER
    ),
    "loadx_demo.orders",
)
keep("overwrite_before", spark.table("loadx_demo.orders"), "order_id")
summary = orders.load(
    spark.createDataFrame([(103, date(2026, 6, 2), 45), (104, date(2026, 6, 2), 90)], ORDER),
    "loadx_demo.orders",
    replace_where="order_date = '2026-06-02'",
)
keep_summary("overwrite_summary", summary)
keep("overwrite_after", summary.table, "order_id")

# COMMAND ----------

VIEW = "customer_id INT, page STRING, viewed_at TIMESTAMP"
views = AppendLoader(spark)
views.load(
    spark.createDataFrame([(1, "/coffee", datetime(2026, 6, 1, 9, 0)), (2, "/mugs", datetime(2026, 6, 1, 9, 5))], VIEW),
    "loadx_demo.page_views",
)
keep("append_before", spark.table("loadx_demo.page_views"), "viewed_at")
summary = views.load(
    spark.createDataFrame([(3, "/coffee", datetime(2026, 6, 2, 8, 30))], VIEW), "loadx_demo.page_views"
)
keep_summary("append_summary", summary)
keep("append_after", summary.table, "viewed_at")

# COMMAND ----------

CHANGE = "op STRING, shipment_id INT, status STRING, changed_at TIMESTAMP"
shipments = CDCLoader(spark)
shipments.load_scd1(
    spark.createDataFrame(
        [("I", 1, "packed", datetime(2026, 6, 1, 10, 0)), ("I", 2, "packed", datetime(2026, 6, 1, 10, 5))], CHANGE
    ),
    "loadx_demo.shipment",
    business_keys="shipment_id",
    sequence_columns="changed_at",
)
keep("cdc_before", spark.table("loadx_demo.shipment"), "shipment_id")
changes = spark.createDataFrame(
    [
        ("U", 1, "delivered", datetime(2026, 6, 2, 15, 0)),
        ("D", 2, None, datetime(2026, 6, 2, 16, 0)),
        ("I", 3, "packed", datetime(2026, 6, 2, 17, 0)),
    ],
    CHANGE,
)
keep("cdc_changes", changes, "shipment_id")
summary = shipments.load_scd1(
    changes, "loadx_demo.shipment", business_keys="shipment_id", sequence_columns="changed_at"
)
keep_summary("cdc_summary", summary)
keep("cdc_after", summary.table, "shipment_id")

# COMMAND ----------

# MAGIC %md ## The project: SQL files, one notebook, three daily runs

# COMMAND ----------

exports = [
    (date(2026, 6, 1), 1, "Priya", "Mumbai"), (date(2026, 6, 1), 2, "Tom", "London"),
    (date(2026, 6, 1), 3, "Mei", "Singapore"),
    (date(2026, 6, 2), 1, "Priya", "Bengaluru"), (date(2026, 6, 2), 2, "Tom", "London"),
    (date(2026, 6, 2), 3, "Mei", "Singapore"), (date(2026, 6, 2), 4, "Lena", "Berlin"),
    (date(2026, 6, 3), 1, "Priya", "Bengaluru"), (date(2026, 6, 3), 3, "Mei", "Singapore"),
    (date(2026, 6, 3), 4, "Lena", "Berlin"),
]
paid = [
    (1, date(2026, 6, 1), 900, "paid"), (2, date(2026, 6, 1), 1100, "paid"), (3, date(2026, 6, 1), 300, "paid"),
    (1, date(2026, 6, 2), 500, "cancelled"), (3, date(2026, 6, 2), 800, "paid"), (4, date(2026, 6, 2), 200, "paid"),
    (1, date(2026, 6, 3), 200, "paid"),
]
raw = OverwriteLoader(spark)
raw.load(
    spark.createDataFrame(exports, "export_date DATE, customer_id INT, name STRING, city STRING"),
    "loadx_demo.raw_customers",
)
raw.load(
    spark.createDataFrame(paid, "customer_id INT, order_date DATE, amount INT, status STRING"),
    "loadx_demo.raw_orders",
)

COLUMNS = ["customer_id", "name", "city", "tier", "valid_from", "valid_until", "active_flag"]
for number, run_date in enumerate(["2026-06-01", "2026-06-02", "2026-06-03"], start=1):
    result = dbutils.notebook.run("dim_customer", 900, {"run_date": run_date})
    captured[f"run{number}_summary"] = [int(n) for n in result.split(",")]
    keep(f"run{number}", spark.table("loadx_demo.dim_customer").select(COLUMNS), "customer_id", "valid_from")

# COMMAND ----------

# MAGIC %md ## The same load as SQL

# COMMAND ----------

import loadx

FILES = ["sql/01_paid_orders.sql", "sql/02_customer_spend.sql", "sql/03_customer.sql"]


@loadx.table(name="loadx_demo.dim_customer", primary_key="customer_id", write_strategy="scd2", validity_type="date")
def dim_customer(run_date):
    return loadx.run_sql_files(spark, FILES, args={"run_date": run_date})


captured["sql"] = str(dim_customer.generate_sql(date(2026, 6, 3)))
print(captured["sql"])

# COMMAND ----------

from importlib.metadata import version

captured["about"] = {"loadx": version("loadx"), "spark": spark.version}
dbutils.notebook.exit(json.dumps(captured))
