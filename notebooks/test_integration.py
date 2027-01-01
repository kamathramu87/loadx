# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "5"
# ///
# MAGIC %md
# MAGIC # Delta integration checks for every loader
# MAGIC This bundle job installs its built wheel, runs every scenario, and cleans up
# MAGIC its uniquely named test tables. All scenarios run even if one fails, and any
# MAGIC failure then fails the job. The block above selects a serverless environment,
# MAGIC because version 1 has Python 3.10 and loadx needs 3.11.

# COMMAND ----------

# ruff: noqa: E402 -- imports must follow the notebook library installation/restart
from __future__ import annotations

import sys
from pathlib import Path

if sys.version_info < (3, 11):  # noqa: UP036 -- this guards against an old environment
    raise RuntimeError(
        f"loadx needs Python 3.11, but this notebook runs {sys.version.split()[0]}. "
        "Choose serverless environment version 2 or later."
    )

notebook_utils = globals()["dbutils"]
notebook_utils.widgets.text("wheel_dir", "")
notebook_utils.widgets.text("test_schema", "")
notebook_utils.widgets.text("sql_warehouse", "")
wheel_dir = notebook_utils.widgets.get("wheel_dir")
if not wheel_dir:
    raise ValueError("Set wheel_dir to the bundle's deployed wheel directory")
wheels = list(Path(wheel_dir).glob("loadx-*.whl"))
if len(wheels) != 1:
    raise ValueError(
        f"Expected exactly one loadx wheel in {wheel_dir}; found {len(wheels)}"
    )
wheel_file = str(wheels[0])

# Databricks provides Spark. Installing dependencies could replace its runtime client.

# COMMAND ----------

# MAGIC %pip install --force-reinstall --no-deps $wheel_file

# COMMAND ----------

globals()["dbutils"].library.restartPython()

# COMMAND ----------

import logging
import time

# A plain import: Databricks forgets the __future__ import when Python restarts, so
# annotations are evaluated in the cells below.
from collections.abc import Callable  # noqa: TC003
from contextlib import contextmanager
from datetime import date, datetime
from functools import cache, partial
from importlib.metadata import version
from pathlib import Path
from tempfile import TemporaryDirectory
from uuid import uuid4

from pyspark.sql import functions as F  # noqa: N812 -- the usual name

from loadx import (
    AppendLoader,
    CDCLoader,
    CDCOperations,
    OverwriteLoader,
    SCD1Loader,
    SCD2ColumnNames,
    SCD2Loader,
    SourceType,
    generate_scd2_sql,
    run_sql_files,
)
from loadx import table as loadx_table
from loadx.exceptions import DataValidationError
from loadx.utils.delta import quote_table

logger = logging.getLogger("loadx.integration")
spark = globals()["spark"]
test_schema = globals()["dbutils"].widgets.get("test_schema")
if not test_schema:
    raise ValueError("Set test_schema to an existing writable catalog.schema")
sql_warehouse = globals()["dbutils"].widgets.get("sql_warehouse")
logger.info("Testing installed loadx %s", version("loadx"))


def require(condition, message):
    if not condition:
        raise AssertionError(message)


def require_rows(df, expected, message):
    actual = sorted(map(tuple, df.collect()), key=repr)
    wanted = sorted(expected, key=repr)
    require(actual == wanted, f"{message}: expected {wanted}, got {actual}")


def require_error(action, error_type, text):
    try:
        action()
    except error_type as error:
        require(text in str(error), f"Expected {text!r} in the error, got: {error}")
    else:
        raise AssertionError(f"Expected an error containing {text!r}")


@contextmanager
def temporary_tables():
    """Give a function that returns unused table names, and drop those tables after."""
    tables = []

    def new_table():
        tables.append(f"{test_schema}.loadx_test_{uuid4().hex}")
        return tables[-1]

    try:
        yield new_table
    finally:
        for table in tables:
            spark.sql(f"DROP TABLE IF EXISTS {quote_table(table)}").collect()


# COMMAND ----------


def test_scd2_history(new_table, custom, incremental):
    table = new_table()
    names = SCD2ColumnNames()
    if custom:
        names = SCD2ColumnNames(
            **{field: f"scd_{field}" for field in names.field_list()}
        )
    loader = SCD2Loader(spark)
    source_type = SourceType.INCREMENTAL if incremental else SourceType.FULL

    def load(day, rows):
        source = spark.createDataFrame(
            [(key, region, city, datetime(2024, 1, day)) for key, region, city in rows],
            "id long, region string, city string, snapshot_date timestamp",
        )
        return loader.load(
            source,
            table,
            ["id", "region"],
            scd_columns=names,
            enable_latest_record_flag=True,
            source_type=source_type,
            open_end_date=None if custom else datetime(9999, 12, 31),
        ).table

    initial = load(1, [(1, "east", "A"), (1, "west", "B"), (2, "east", "C")])
    require(initial.count() == 3, "initial.count() == 3")
    require(
        "upsert_flag" not in initial.columns, "'upsert_flag' not in initial.columns"
    )
    original_west = initial.filter("id = 1 AND region = 'west'").first().asDict()
    next_rows = [(1, "east", "D"), (1, "west", "B"), (3, "east", "E")]
    history = load(2, next_rows)
    require(history.count() == 5, "history.count() == 5")
    east = (
        history.filter("id = 1 AND region = 'east'").orderBy(names.valid_from).collect()
    )
    require(
        [r.city for r in east] == ["A", "D"], "[r.city for r in east] == ['A', 'D']"
    )
    require(
        east[0][names.valid_until] == datetime(2024, 1, 2),
        "east[0][names.valid_until] == datetime(2024, 1, 2)",
    )
    require(not east[0][names.active_flag], "not east[0][names.active_flag]")
    require(east[1][names.active_flag], "east[1][names.active_flag]")
    require(
        history.filter("id = 1 AND region = 'west'").first().asDict() == original_west,
        "history.filter(\"id = 1 AND region = 'west'\").first().asDict() == original_west",
    )
    absent = history.filter("id = 2").first()
    require(
        absent[names.active_flag] == incremental,
        "absent[names.active_flag] == incremental",
    )
    if not incremental:
        require(absent[names.delete_flag], "absent[names.delete_flag]")
    else:
        require(
            names.delete_flag not in history.columns,
            "names.delete_flag not in history.columns",
        )
    before = {tuple(r) for r in history.collect()}
    require(
        {tuple(r) for r in load(2, next_rows).collect()} == before,
        "{tuple(r) for r in load(2, next_rows).collect()} == before",
    )
    final = load(3, [*next_rows, (2, "east", "C")])
    require(
        final.count() == (5 if incremental else 6),
        "final.count() == (5 if incremental else 6)",
    )
    require(
        final.filter(names.latest_record_flag).count() == 4,
        "final.filter(names.latest_record_flag).count() == 4",
    )
    if not incremental:
        old = final.filter("id = 2").orderBy(names.valid_from).first()
        require(not old[names.latest_record_flag], "not old[names.latest_record_flag]")


def test_scd2_existing_empty_target_and_invalid_batch(new_table):
    table = new_table()
    loader = SCD2Loader(spark)

    def source(day, cities):
        return spark.createDataFrame(
            [(1, city, datetime(2024, 1, day)) for city in cities],
            "id long, city string, snapshot_date timestamp",
        )

    empty = (
        loader.transform(source(1, ["A"]), "id", source_type=SourceType.INCREMENTAL)
        .limit(0)
        .drop("snapshot_date", "upsert_flag")
    )
    empty.write.format("delta").mode("error").saveAsTable(quote_table(table))
    loader.load(source(1, ["A"]), table, "id", source_type=SourceType.INCREMENTAL)
    history = loader.load(
        source(2, ["B"]), table, "id", source_type=SourceType.INCREMENTAL
    ).table
    require(
        "snapshot_date" not in history.columns, "'snapshot_date' not in history.columns"
    )
    rows = history.orderBy("valid_from").collect()
    require(
        [r.city for r in rows] == ["A", "B"], "[r.city for r in rows] == ['A', 'B']"
    )
    require(
        rows[0].valid_until == datetime(2024, 1, 2),
        "rows[0].valid_until == datetime(2024, 1, 2)",
    )
    before = {tuple(r) for r in rows}
    try:
        loader.load(
            source(3, ["C", "D"]), table, "id", source_type=SourceType.INCREMENTAL
        )
    except DataValidationError as error:
        require("conflicting rows" in str(error), "Expected conflicting-row validation")
    else:
        raise AssertionError("Conflicting source rows were accepted")
    require(
        {tuple(r) for r in spark.table(quote_table(table)).collect()} == before,
        "{tuple(r) for r in spark.table(quote_table(table)).collect()} == before",
    )


# COMMAND ----------


def test_scd1(new_table):
    table = new_table()
    loader = SCD1Loader(spark)

    def load(*rows):
        source = spark.createDataFrame(rows, "id int, region string, city string")
        return loader.load(source, table, ["id", "region"]).table

    first = [(1, "east", "A"), (1, "west", "B"), (2, "east", None), (3, "east", "C")]
    require_rows(load(*first, first[0]), first, "First load")
    # One change, one null filled in, one unchanged, one new, and one key left out.
    batch = [(1, "east", "X"), (1, "west", "B"), (2, "east", "Y"), (4, "east", "D")]
    expected = [*batch, (3, "east", "C")]
    require_rows(load(*batch), expected, "Upsert")
    require_rows(load(*batch), expected, "Repeated upsert")
    require_error(
        lambda: load((1, "east", "P"), (1, "east", "Q")), DataValidationError, "key"
    )
    require_rows(spark.table(quote_table(table)), expected, "After a rejected load")


# COMMAND ----------


def test_scd1_snapshots(new_table):
    table = new_table()

    def load(*rows):
        source = spark.createDataFrame(rows, "id int, day string, city string")
        source = source.selectExpr("id", "to_date(day) AS day", "city")
        result = SCD1Loader(spark).load(source, table, "id", date_column="day").table
        return result.selectExpr("id", "string(day) AS day", "city")

    # Key 2 is missing from the second snapshot.
    first = load((1, "2024-01-02", "B"), (1, "2024-01-01", "A"), (2, "2024-01-01", "C"))
    expected = [(1, "2024-01-02", "B"), (2, "2024-01-01", "C")]
    require_rows(first, expected, "Two snapshots")
    # The older row is skipped and the newer one is applied.
    second = load((1, "2024-01-01", "A"), (2, "2024-01-03", "D"))
    expected = [(1, "2024-01-02", "B"), (2, "2024-01-03", "D")]
    require_rows(second, expected, "Late and new snapshots")


# COMMAND ----------


def test_overwrite(new_table):
    table = new_table()
    loader = OverwriteLoader(spark)

    def rows(*values):
        return spark.createDataFrame(values, "id int, region string, amount int")

    first = [(1, "EU", 10), (2, "UK", 20), (3, "US", 30)]
    require_rows(loader.load(rows(*first), table).table, first, "First load")
    # Columns are matched by name, and duplicate rows are kept.
    reordered = rows((4, "EU", 40), (4, "EU", 40)).select("amount", "region", "id")
    sliced = [(4, "EU", 40), (4, "EU", 40), (3, "US", 30)]
    for attempt in ("Slice", "Repeated slice"):
        result = loader.load(
            reordered, table, replace_where="region IN ('EU', 'UK')"
        ).table
        require_rows(result, sliced, attempt)
    require_error(
        lambda: loader.load(
            rows((5, "US", 50)), table, replace_where="region = 'EU'"
        ).table,
        DataValidationError,
        "replace_where",
    )
    require_rows(spark.table(quote_table(table)), sliced, "After a rejected load")
    require_rows(
        loader.load(rows((6, "US", 60)), table).table, [(6, "US", 60)], "Whole table"
    )


# COMMAND ----------


def test_append(new_table):
    table = new_table()
    loader = AppendLoader(spark)

    def rows(*values):
        return spark.createDataFrame(list(values), "id int, kind string")

    first = [(1, "click"), (2, "view")]
    require_rows(loader.load(rows(*first), table).table, first, "First load")
    # Columns are matched by name, and a repeated row is stored again.
    second = rows((1, "click"), (3, "buy")).select("kind", "id")
    expected = [*first, (1, "click"), (3, "buy")]
    require_rows(loader.load(second, table).table, expected, "Second load")
    require_rows(loader.load(rows(), table).table, expected, "Empty load")
    require_error(
        lambda: loader.load(rows((4, "buy")).drop("kind"), table).table,
        DataValidationError,
        "columns differ",
    )
    require_rows(spark.table(quote_table(table)), expected, "After a rejected load")


# COMMAND ----------


def test_load_summary(new_table):
    """The counts come from Delta, which may report them differently here."""

    def rows(*values):
        return spark.createDataFrame(list(values), "id int, v string")

    def require_counts(summary, expected, message):
        counts = (summary.rows_inserted, summary.rows_updated, summary.rows_deleted)
        require(counts == expected, f"{message}: expected {expected}, got {summary}")

    append, appended = AppendLoader(spark), new_table()
    first = rows((1, "a"), (2, "b"), (3, "c"))
    require_counts(append.load(first, appended), (3, 0, 0), "First load")
    require_counts(append.load(rows((4, "d")), appended), (1, 0, 0), "Append")
    require_counts(append.load(rows(), appended), (0, 0, 0), "Empty append")

    overwrite, overwritten = OverwriteLoader(spark), new_table()
    overwrite.load(first, overwritten)
    part = overwrite.load(rows((1, "x")), overwritten, replace_where="id < 3")
    require_counts(part, (1, 0, 2), "Slice")
    whole = overwrite.load(rows((9, "z")), overwritten)
    require(whole.rows_inserted == 1, f"Whole table: {whole}")

    scd1, merged = SCD1Loader(spark), new_table()
    scd1.load(first, merged, "id")
    changed = rows((1, "x"), (2, "b"), (4, "d"))
    require_counts(scd1.load(changed, merged, "id"), (1, 1, 0), "Merge")


# COMMAND ----------


def test_preview(new_table):
    """A preview must match its load and leave the table alone."""

    def rows(*values):
        return spark.createDataFrame(
            list(values), "id int, v string, seq timestamp, op string"
        )

    def require_same(preview, load, table, expected):
        before = spark.table(quote_table(table)).count()
        kinds = [row["_change_type"] for row in preview().collect()]
        counts = tuple(kinds.count(kind) for kind in ("insert", "update", "delete"))
        require(counts == expected, f"Preview: expected {expected}, got {counts}")
        require(spark.table(quote_table(table)).count() == before, "Preview wrote rows")
        summary = load()
        loaded = (summary.rows_inserted, summary.rows_updated, summary.rows_deleted)
        require(loaded == expected, f"Load: expected {expected}, got {summary}")

    day1, day2 = datetime(2024, 1, 1), datetime(2024, 1, 2)
    first = rows((1, "a", day1, "I"), (2, "b", day1, "I"))
    second = rows((1, "x", day2, "U"), (2, None, day2, "D"), (3, "c", day2, "I"))
    loader = CDCLoader(spark)
    for preview, load, expected in (
        (loader.preview_scd1, loader.load_scd1, (1, 1, 1)),
        (loader.preview_scd2, loader.load_scd2, (2, 2, 0)),
    ):
        table = new_table()
        load(first, table, "id", "seq")
        arguments = (second, table, "id", "seq")
        require_same(
            partial(preview, *arguments), partial(load, *arguments), table, expected
        )

    scd1, table = SCD1Loader(spark), new_table()
    scd1.load(first, table, "id")
    changed = rows((1, "x", day2, "I"), (2, "b", day1, "I"), (3, "c", day2, "I"))
    arguments = (changed, table, "id")
    require_same(
        partial(scd1.preview, *arguments),
        partial(scd1.load, *arguments),
        table,
        (1, 1, 0),
    )

    overwrite = OverwriteLoader(spark)
    arguments = (rows((1, "z", day2, "I")), table, "id < 3")
    require_same(
        partial(overwrite.preview, *arguments),
        partial(overwrite.load, *arguments),
        table,
        (1, 0, 2),
    )


# COMMAND ----------


def test_declared_table(new_table):
    @loadx_table(name=new_table(), primary_key="id", write_strategy="scd2")
    def dim(day, *rows):
        source = spark.createDataFrame(rows, "id int, city string")
        return source.selectExpr("*", f"'2024-01-{day:02d}' AS snapshot_date")

    dim.load(1, (1, "A"), (2, "B"))
    result = dim.load(2, (1, "C"), (2, "B")).table.select("id", "city", "active_flag")
    expected = [(1, "A", False), (1, "C", True), (2, "B", True)]
    require_rows(result, expected, "Second load")


def test_pipeline_as_sql(new_table, execute):
    """The script of SQL and DataFrame steps must write the same table as load()."""
    orders = new_table()
    spark.sql(
        f"CREATE TABLE {quote_table(orders)} AS SELECT * FROM VALUES "  # noqa: S608 -- test data
        "(1, ' Ann ', 900.5, DATE '2024-01-01'), (1, ' Ann ', 200, DATE '2024-01-02'), "
        "(2, 'Bob', 50, DATE '2024-01-01') AS t(id, name, amount, day)"
    ).collect()

    def spent(day):
        return spark.sql(
            "SELECT id, name, sum(amount) AS spent, "  # noqa: S608 -- test data
            f"DATE '2024-01-{day:02d}' AS snapshot_date FROM {quote_table(orders)} "
            f"WHERE day <= DATE '2024-01-{day:02d}' GROUP BY id, name"
        )

    def clean(rows):
        return rows.withColumn("name", F.trim("name"))

    def add_tier(rows, gold_from):
        is_gold = F.col("spent") >= gold_from
        return rows.withColumn("tier", F.when(is_gold, "gold").otherwise("standard"))

    def declare():
        @loadx_table(name=new_table(), primary_key="id", write_strategy="scd2")
        def customers(day):
            return spent(day).transform(clean).transform(add_tier, gold_from=1000)

        return customers

    expected, actual = declare(), declare()
    for day in (1, 2):
        table = expected.load(day).table
        for statement in actual.generate_sql(day).statements:
            execute(statement)
        wanted = [tuple(row) for row in table.drop("insert_date").collect()]
        result = spark.table(quote_table(actual.name)).drop("insert_date")
        require_rows(result, wanted, f"Day {day}")


# COMMAND ----------


def test_full_history(new_table):
    """A rebuild must add older history, and must not lose any."""
    archive = spark.sql(
        "SELECT * FROM VALUES (1, 'A', DATE '2024-01-01'), (2, 'B', DATE '2024-01-01'), "
        "(1, 'C', DATE '2024-01-02'), (2, 'B', DATE '2024-01-02'), "
        "(1, 'C', DATE '2024-01-03') AS t(id, city, snapshot_date)"
    )
    loader = SCD2Loader(spark)
    daily, rebuilt = new_table(), new_table()
    for day in (1, 2, 3):
        loader.load(archive.filter(f"day(snapshot_date) = {day}"), daily, "id")
    wanted = list(
        map(tuple, spark.table(quote_table(daily)).drop("insert_date").collect())
    )
    newest = archive.filter("day(snapshot_date) = 3")
    loader.load(newest, rebuilt, "id")
    for _ in range(2):
        result = loader.load(archive, rebuilt, "id", full_history=True).table
        require_rows(result.drop("insert_date"), wanted, "Rebuilt history")
    require_error(
        lambda: loader.load(newest, rebuilt, "id", full_history=True),
        DataValidationError,
        "older versions would be lost",
    )
    summary = loader.load(newest, rebuilt, "id")
    require(summary.rows_inserted == 0, "No new versions after a rebuild")


# COMMAND ----------


def test_sql_files(new_table, execute):
    """SQL files that read each other must load, with parameters, also as a script."""
    orders = new_table()
    spark.sql(
        f"CREATE TABLE {quote_table(orders)} AS SELECT * FROM VALUES "  # noqa: S608 -- test data
        "(1, 60, DATE '2024-01-01'), (1, 60, DATE '2024-01-02'), "
        "(2, 5, DATE '2024-01-01') AS t(id, amount, day)"
    ).collect()
    texts = {
        "01_paid": f"SELECT id, amount FROM {quote_table(orders)} "  # noqa: S608 -- test data
        "WHERE day <= :run_date;",
        "02_spent_by_id": "CREATE OR REPLACE TEMP VIEW spent AS\n"
        "SELECT id, sum(amount) AS spent FROM paid GROUP BY id -- end",
        "03_tiers": "SELECT id, IF(spent >= 100, 'gold', 'standard') AS tier, "
        ":run_date AS snapshot_date FROM spent",
    }
    # Another table's view of the same name, which must not be read.
    spark.sql("CREATE OR REPLACE TEMP VIEW paid AS SELECT 9 AS id, 1 AS amount")

    with TemporaryDirectory() as folder:
        files = [Path(folder, f"{name}.sql") for name in texts]
        for file, text in zip(files, texts.values(), strict=True):
            file.write_text(text)

        def declare():
            @loadx_table(name=new_table(), primary_key="id", write_strategy="scd2")
            def tiers(run_date):
                return run_sql_files(spark, files, args={"run_date": run_date})

            return tiers

        loaded, generated = declare(), declare()
        for day in (1, 2):
            loaded.load(date(2024, 1, day))
            for statement in generated.generate_sql(date(2024, 1, day)).statements:
                execute(statement)
    for name in (loaded.name, generated.name):
        require_rows(
            spark.table(quote_table(name)).select("id", "tier", "active_flag"),
            [(1, "standard", False), (1, "gold", True), (2, "standard", True)],
            name,
        )


# COMMAND ----------


def test_new_columns(new_table):
    history, current = new_table(), new_table()

    def source(day, rows, extra=""):
        return spark.createDataFrame(
            [(key, city, f"2024-01-{day:02d}", *more) for key, city, *more in rows],
            f"id int, city string, snapshot_date string{extra}",
        )

    first = source(1, [(1, "A"), (2, "B")])
    second = source(2, [(1, "A", "x"), (2, "B", None)], ", tier string")
    SCD2Loader(spark).load(first, history, "id")
    SCD1Loader(spark).load(first, current, "id")
    require_error(
        lambda: SCD2Loader(spark).load(second, history, "id").table,
        DataValidationError,
        "tier",
    )
    result = SCD2Loader(spark).load(second, history, "id", add_new_columns=True).table
    require_rows(
        result.select("id", "tier", "active_flag"),
        [(1, None, False), (1, "x", True), (2, None, True)],
        "History",
    )
    result = SCD1Loader(spark).load(second, current, "id", add_new_columns=True).table
    require_rows(result.select("id", "tier"), [(1, "x"), (2, None)], "Current rows")
    # Replaces key 1 only, and adds one more column.
    third = source(3, [(1, "C", "y", 5)], ", tier string, score int")
    result = (
        OverwriteLoader(spark)
        .load(third, current, replace_where="id = 1", add_new_columns=True)
        .table
    )
    require_rows(
        result.select("id", "tier", "score"), [(1, "y", 5), (2, None, None)], "Slice"
    )


# COMMAND ----------


def run_in_notebook(statement):
    """Run one SQL statement on the job's own compute and return its row count."""
    return len(spark.sql(statement).collect())


@cache
def warehouse_client():
    """A Databricks client, signed in as the job, and the ID of the warehouse to use."""
    from databricks.sdk import WorkspaceClient

    client = WorkspaceClient()
    if sql_warehouse != "any":
        return client, sql_warehouse
    # Lists only the warehouses that the job's identity may use.
    warehouse = next(iter(client.warehouses.list()), None)
    if warehouse is None:
        raise RuntimeError(
            "No SQL warehouse is available. Give the job's identity the "
            "'Can use' permission on one."
        )
    return client, warehouse.id


def run_in_warehouse(statement, timeout_seconds=600):
    """Run one SQL statement in a SQL warehouse and return its row count."""
    from databricks.sdk.service.sql import StatementState

    client, warehouse_id = warehouse_client()
    api = client.statement_execution
    deadline = time.monotonic() + timeout_seconds
    # The call returns after 50 seconds at most, and the statement then keeps running.
    response = api.execute_statement(statement, warehouse_id, wait_timeout="50s")
    while response.status.state in (StatementState.PENDING, StatementState.RUNNING):
        if time.monotonic() > deadline:
            api.cancel_execution(response.statement_id)
            raise TimeoutError(f"SQL warehouse took over {timeout_seconds} seconds")
        time.sleep(5)
        response = api.get_statement(response.statement_id)
    if response.status.state != StatementState.SUCCEEDED:
        error = response.status.error
        raise RuntimeError(error.message if error else str(response.status.state))
    return (response.manifest and response.manifest.total_row_count) or 0


def test_generated_sql(new_table, incremental, execute, **validity):
    """The script must write the same rows as load(), which runs beside it.

    `execute` runs one SQL statement and returns its row count.
    """
    source, expected, actual = new_table(), new_table(), new_table()
    options = {
        "business_keys": "id",
        "source_type": SourceType.INCREMENTAL if incremental else SourceType.FULL,
        "enable_latest_record_flag": True,
        **validity,
    }

    def script(day, rows):
        batch = spark.createDataFrame(
            [(key, city, f"2024-01-{day:02d}") for key, city in rows],
            "id int, city string, snapshot_date string",
        )
        OverwriteLoader(spark).load(batch, source)
        return batch, generate_scd2_sql(source, actual, batch.columns, **options)

    def run(sql):
        for statement in sql.statements:
            execute(statement)

    def stored(table):
        return spark.table(quote_table(table)).drop("insert_date")

    # Create, then change, delete and add, then reappear, then nothing changes.
    days = [
        [(1, "A"), (2, "B"), (3, None)],
        [(1, "C"), (3, None), (4, "D")],
        [(1, "C"), (2, "B"), (3, "E"), (4, "D")],
        [(1, "C"), (2, "B"), (3, "E"), (4, "D")],
    ]
    for day, rows in enumerate(days, start=1):
        batch, sql = script(day, rows)
        execute(sql.create_table)
        previewed = execute(sql.preview)
        require((previewed == 0) == (day == 4), f"Day {day} previewed {previewed} rows")
        run(sql)
        SCD2Loader(spark).load(batch, expected, **options)
        wanted = [tuple(r) for r in stored(expected).collect()]
        require_rows(stored(actual), wanted, f"Day {day}")

    before = [tuple(r) for r in stored(actual).collect()]
    _, conflicting = script(5, [(1, "P"), (1, "Q")])
    # The error class differs between Spark Connect and classic sessions.
    require_error(lambda: run(conflicting), Exception, "loadx:")
    require_rows(stored(actual), before, "After a rejected script")


# COMMAND ----------


CHANGE_SCHEMA = "op string, id int, city string, changed_at string, pos long"
SEQUENCE = ["changed_at", "pos"]


def change_records(*rows):
    return spark.createDataFrame(
        [
            (op, key, city, f"2024-01-{day:02d}", pos)
            for op, key, city, day, pos in rows
        ],
        CHANGE_SCHEMA,
    )


def test_cdc_scd1(new_table):
    table = new_table()
    # SQL Server codes: 1 delete, 2 insert, 3 row before update, 4 row after update
    codes = CDCOperations(upsert=("2", "4"), delete=("1",), ignore=("3",))

    def load(*rows):
        return (
            CDCLoader(spark)
            .load_scd1(change_records(*rows), table, "id", SEQUENCE, operations=codes)
            .table.select("id", "city")
        )

    # Key 1 changes twice in one batch, listed out of order.
    first = load(("4", 1, "B", 1, 3), ("2", 1, "A", 1, 1), ("2", 2, "C", 1, 2))
    require_rows(first, [(1, "B"), (2, "C")], "First batch")
    batch = [
        ("3", 1, "B", 2, 4),
        ("4", 1, "D", 2, 5),
        ("1", 2, None, 2, 6),
        ("2", 3, "E", 2, 7),
    ]
    expected = [(1, "D"), (3, "E")]
    require_rows(load(*batch), expected, "Update, delete and insert")
    require_rows(load(*batch), expected, "Repeated batch")
    require_rows(load(("4", 1, "late", 1, 9)), expected, "Late change")
    require_error(lambda: load(("9", 1, "Z", 3, 8)), DataValidationError, "operation")
    require_rows(
        spark.table(quote_table(table)).select("id", "city"),
        expected,
        "After a rejected batch",
    )


def test_cdc_scd2(new_table):
    table = new_table()

    def versions(df):
        return df.selectExpr(
            "id",
            "city",
            "date_format(valid_from, 'MM-dd')",
            "date_format(valid_until, 'yyyy-MM-dd')",
            "active_flag",
            "delete_flag",
        )

    def load(*rows):
        changes = change_records(*rows)
        return versions(
            CDCLoader(spark).load_scd2(changes, table, "id", SEQUENCE).table
        )

    # The table starts from a full snapshot and continues from the change feed.
    snapshot = spark.createDataFrame(
        [(1, "A", "2024-01-01"), (2, "B", "2024-01-01")],
        "id int, city string, changed_at string",
    )
    SCD2Loader(spark).load(snapshot, table, "id", date_column="changed_at")
    batch = [
        ("U", 1, "C", 2, 1),
        ("U", 1, "D", 3, 2),
        ("D", 2, None, 3, 3),
        ("I", 3, "E", 3, 4),
    ]
    end = "9999-12-31"
    expected = [
        (1, "A", "01-01", "2024-01-02", False, False),
        (1, "C", "01-02", "2024-01-03", False, False),
        (1, "D", "01-03", end, True, False),
        (2, "B", "01-01", "2024-01-03", False, True),
        (3, "E", "01-03", end, True, False),
    ]
    require_rows(load(*batch), expected, "Changes after a snapshot")
    require_rows(load(*batch), expected, "Repeated batch")
    require_rows(load(("U", 1, "late", 2, 9)), expected, "Late change")
    require_rows(load(), expected, "Empty batch")
    returned = load(("I", 2, "F", 5, 5))
    expected.append((2, "F", "01-05", end, True, False))
    require_rows(returned, expected, "Key added again after its delete")


def test_cdc_from_delta_change_data_feed(new_table):
    """Real change records, as documented for Delta change data feed."""
    source, current, history = new_table(), new_table(), new_table()
    name = quote_table(source)
    for statement in (
        f"CREATE TABLE {name} (id INT, city STRING) USING DELTA "
        "TBLPROPERTIES (delta.enableChangeDataFeed = true)",
        f"INSERT INTO {name} VALUES (1, 'A'), (2, 'B'), (3, 'C')",  # noqa: S608 -- quoted name
        f"UPDATE {name} SET city = 'X' WHERE id = 1",  # noqa: S608 -- quoted name
        f"DELETE FROM {name} WHERE id = 2",  # noqa: S608 -- quoted name
    ):
        spark.sql(statement).collect()
    feed = (
        spark.read.option("readChangeFeed", "true")
        .option("startingVersion", 0)
        .table(name)
    )
    options = {
        "business_keys": "id",
        "sequence_columns": ["_commit_timestamp", "_commit_version"],
        "operation_column": "_change_type",
    }
    loader = CDCLoader(spark)
    result = loader.load_scd1(feed, current, **options).table
    require_rows(result.select("id", "city"), [(1, "X"), (3, "C")], "Current rows")
    result = loader.load_scd2(feed, history, **options).table
    require_rows(
        result.select("id", "city", "active_flag", "delete_flag"),
        [
            (1, "A", False, False),
            (1, "X", True, False),
            (2, "B", False, True),
            (3, "C", True, False),
        ],
        "History",
    )


# COMMAND ----------

scenarios: dict[str, Callable] = {}
for incremental in (False, True):
    for custom in (False, True):
        scenarios[f"SCD2: incremental={incremental}, custom_metadata={custom}"] = (
            partial(test_scd2_history, custom=custom, incremental=incremental)
        )
scenarios["SCD2: empty target, optional snapshot_date, conflicting input"] = (
    test_scd2_existing_empty_target_and_invalid_batch
)
scenarios["SCD2: full history"] = test_full_history
scenarios["SCD1"] = test_scd1
scenarios["SCD1 snapshots"] = test_scd1_snapshots
scenarios["Overwrite: whole table and slice"] = test_overwrite
scenarios["Append"] = test_append
scenarios["Load summary"] = test_load_summary
scenarios["Preview"] = test_preview
scenarios["Declared with loadx.table"] = test_declared_table
scenarios["New source columns"] = test_new_columns
sql_engines = {"notebook": run_in_notebook}
if sql_warehouse:
    sql_engines["SQL warehouse"] = run_in_warehouse
else:
    logger.info("Skipping the SQL warehouse scenarios: sql_warehouse is not set")
for engine, execute in sql_engines.items():
    scenarios[f"Whole pipeline as SQL in {engine}"] = partial(
        test_pipeline_as_sql, execute=execute
    )
    scenarios[f"SQL files in {engine}"] = partial(test_sql_files, execute=execute)
    for incremental in (False, True):
        scenarios[
            f"Generated SQL in {engine} matches load(): incremental={incremental}"
        ] = partial(test_generated_sql, incremental=incremental, execute=execute)
    for validity_type in ("timestamp", "date"):
        scenarios[
            f"Generated SQL in {engine} matches load(): inclusive {validity_type}s"
        ] = partial(
            test_generated_sql,
            incremental=False,
            execute=execute,
            validity_type=validity_type,
            validity_end="inclusive",
        )
scenarios["CDC without history"] = test_cdc_scd1
scenarios["CDC with history, after a snapshot"] = test_cdc_scd2
scenarios["CDC from Delta change data feed"] = test_cdc_from_delta_change_data_feed

results = []
for scenario, check in scenarios.items():
    try:
        with temporary_tables() as new_table:
            check(new_table)
    except Exception as error:
        # Keep going, so that one run reports every problem.
        logger.exception("FAILED: %s", scenario)
        results.append((scenario, "FAILED", f"{type(error).__name__}: {error}"[:2000]))
    else:
        logger.info("PASSED: %s", scenario)
        results.append((scenario, "PASSED", ""))
globals()["display"](
    spark.createDataFrame(results, "scenario string, result string, error string")
)

# COMMAND ----------

failed = [f"{scenario}: {error}" for scenario, _, error in results if error]
if failed:
    raise AssertionError(
        f"{len(failed)} of {len(results)} scenarios failed\n" + "\n".join(failed)
    )
globals()["dbutils"].notebook.exit(
    f"All {len(results)} Delta integration scenarios passed"
)
