"""load() against real local Delta tables."""

from __future__ import annotations

import time
from datetime import datetime, timezone

import pyspark.sql.functions as f
import pytest

from loadx import SCD2Loader, SourceType, generate_scd2_sql
from loadx.exceptions import DataValidationError, OldDataExceptionError
from loadx.scd2.delta import LAST_SNAPSHOT_PROPERTY

SOURCE_TYPES = [SourceType.FULL, SourceType.INCREMENTAL]


@pytest.fixture
def process_time_zone(monkeypatch):
    """Change the time zone Python uses to interpret naive datetimes."""

    def change(name):
        monkeypatch.setenv("TZ", name)
        time.tzset()

    yield change
    monkeypatch.undo()
    time.tzset()


def snapshot(spark, day, rows):
    return spark.createDataFrame(
        [(key, city, f"2024-01-{day:02d}") for key, city in rows],
        "id int, city string, snapshot_date string",
    )


def history(df):
    """Rows as (id, city, valid_from, valid_until), independent of Python's time zone."""
    return sorted(
        tuple(row)
        for row in df.select(
            "id",
            "city",
            f.date_format("valid_from", "yyyy-MM-dd HH:mm"),
            f.date_format("valid_until", "yyyy-MM-dd HH:mm"),
        ).collect()
    )


OPEN = "9999-12-31 00:00"
JAN = "2024-01-{:02d} 00:00".format


def test_load_merges_changes_deletions_and_reappearances(spark, table):
    loader = SCD2Loader(spark)
    loader.load(snapshot(spark, 1, [(1, "A"), (2, "B")]), table, "id")
    loader.load(snapshot(spark, 2, [(1, "C")]), table, "id")
    result = loader.load(snapshot(spark, 3, [(1, "C"), (2, "B")]), table, "id").table
    assert history(result) == [
        (1, "A", JAN(1), JAN(2)),
        (1, "C", JAN(2), OPEN),
        (2, "B", JAN(1), JAN(2)),
        (2, "B", JAN(3), OPEN),
    ]


@pytest.mark.parametrize("source_type", SOURCE_TYPES)
def test_late_snapshot_after_unchanged_load_is_rejected(spark, table, source_type):
    loader = SCD2Loader(spark)
    loader.load(snapshot(spark, 1, [(1, "A")]), table, "id", source_type=source_type)
    loader.load(snapshot(spark, 5, [(1, "A")]), table, "id", source_type=source_type)
    with pytest.raises(OldDataExceptionError, match="2024-01-0"):
        loader.load(
            snapshot(spark, 3, [(1, "late")]), table, "id", source_type=source_type
        )
    assert history(spark.table(table)) == [(1, "A", JAN(1), OPEN)]


def test_late_snapshot_after_deletion_is_rejected_without_recorded_date(spark, table):
    """Tables written before the snapshot date was recorded fall back to valid_until."""
    loader = SCD2Loader(spark)
    loader.load(snapshot(spark, 1, [(1, "A"), (2, "B")]), table, "id")
    loader.load(snapshot(spark, 5, [(1, "A")]), table, "id")
    spark.sql(f"ALTER TABLE {table} UNSET TBLPROPERTIES ('{LAST_SNAPSHOT_PROPERTY}')")
    with pytest.raises(OldDataExceptionError):
        loader.load(snapshot(spark, 3, [(1, "A"), (2, "B")]), table, "id")


def test_corrected_snapshot_for_the_same_date_is_applied(spark, table):
    """Re-sending the latest date still works when that date changed nothing before."""
    loader = SCD2Loader(spark)
    loader.load(snapshot(spark, 1, [(1, "A"), (2, "B")]), table, "id")
    loader.load(snapshot(spark, 5, [(1, "A"), (2, "B")]), table, "id")
    corrected = snapshot(spark, 5, [(1, "C"), (2, "B")])
    expected = [
        (1, "A", JAN(1), JAN(5)),
        (1, "C", JAN(5), OPEN),
        (2, "B", JAN(1), OPEN),
    ]
    assert history(loader.load(corrected, table, "id").table) == expected
    assert history(loader.load(corrected, table, "id").table) == expected


def test_backlog_skips_snapshots_older_than_the_last_load(spark, table):
    loader = SCD2Loader(spark)
    loader.load(snapshot(spark, 1, [(1, "A")]), table, "id")
    loader.load(snapshot(spark, 5, [(1, "A")]), table, "id")
    backlog = snapshot(spark, 3, [(1, "late")]).union(snapshot(spark, 6, [(1, "B")]))
    assert history(loader.load(backlog, table, "id").table) == [
        (1, "A", JAN(1), JAN(6)),
        (1, "B", JAN(6), OPEN),
    ]


def test_emptied_table_can_be_rebuilt_from_an_older_snapshot(spark, table):
    loader = SCD2Loader(spark)
    loader.load(snapshot(spark, 5, [(1, "A")]), table, "id")
    spark.sql(f"DELETE FROM {table}")
    loader.load(snapshot(spark, 1, [(1, "A")]), table, "id")
    result = loader.load(snapshot(spark, 2, [(1, "B")]), table, "id").table
    assert history(result) == [(1, "A", JAN(1), JAN(2)), (1, "B", JAN(2), OPEN)]


@pytest.mark.parametrize("open_end", [datetime(9999, 12, 31), None])
def test_python_time_zone_change_keeps_history(
    spark, table, process_time_zone, open_end
):
    loader = SCD2Loader(spark)
    process_time_zone("UTC")
    loader.load(snapshot(spark, 1, [(1, "A")]), table, "id", open_end_date=open_end)
    process_time_zone("Asia/Kolkata")
    result = loader.load(
        snapshot(spark, 2, [(1, "A")]), table, "id", open_end_date=open_end
    ).table
    assert history(result) == [(1, "A", JAN(1), OPEN if open_end else None)]


def test_different_open_end_date_is_rejected(spark, table):
    loader = SCD2Loader(spark)
    loader.load(snapshot(spark, 1, [(1, "A")]), table, "id")
    with pytest.raises(DataValidationError, match="open_end_date"):
        loader.load(
            snapshot(spark, 2, [(1, "A")]),
            table,
            "id",
            open_end_date=datetime(2999, 12, 31),
        )


def test_time_zone_aware_open_end_date_is_an_exact_instant(spark, table):
    loader = SCD2Loader(spark)
    open_end = datetime(2999, 12, 31, tzinfo=timezone.utc)
    loader.load(snapshot(spark, 1, [(1, "A")]), table, "id", open_end_date=open_end)
    result = loader.load(
        snapshot(spark, 2, [(1, "B")]), table, "id", open_end_date=open_end
    ).table
    stored = result.filter("active_flag").select(f.unix_micros("valid_until")).first()
    assert stored[0] == int(open_end.timestamp()) * 1_000_000
    assert result.count() == 2


def insert_dates(spark, table):
    rows = spark.table(table).select("id", "city", f.unix_micros("insert_date"))
    return {(key, city): written for key, city, written in rows.collect()}


@pytest.mark.parametrize("use_sql", [False, True])
def test_updating_a_version_keeps_its_insert_date(spark, table, use_sql):
    def load(day, rows):
        df = snapshot(spark, day, rows)
        options = {"enable_latest_record_flag": True}
        if not use_sql:
            SCD2Loader(spark).load(df, table, "id", **options)
            return
        view = f"{table}_source"
        df.createOrReplaceTempView(view)
        script = generate_scd2_sql(view, table, df.columns, "id", **options)
        for statement in script.statements:
            spark.sql(statement).collect()
        spark.catalog.dropTempView(view)

    load(1, [(1, "A"), (2, "B"), (3, "C")])
    first = insert_dates(spark, table)
    # Key 1 changes and key 2 is deleted, which closes both versions.
    load(2, [(1, "Z"), (3, "C")])
    second = insert_dates(spark, table)
    assert second.pop((1, "Z")) > first[(1, "A")]
    assert second == first


def test_columns_with_dots_and_backticks(spark, table):
    """Such names must not be read as struct fields."""
    columns = ["customer.id", "address.city", "tick`name", "audit.at", "as.of"]
    renamed = {"valid_from": "valid.from", "valid_until": "valid.until"}
    options = {
        "business_keys": "customer.id",
        "date_column": "as.of",
        "ignore_columns": ["audit.at"],
        "non_copy_fields": ["raw.file"],
        "scd_columns": {**renamed, "row_hash": "row.hash", "active_flag": "is.active"},
        "enable_latest_record_flag": True,
    }

    def load(rows):
        df = spark.createDataFrame(rows, "a int, b string, c string, d int, e string")
        df = df.toDF(*columns).withColumn("raw.file", f.lit("x"))
        return SCD2Loader(spark).load(df, table, **options).table

    load([(1, "A", "x", 1, "2024-01-01"), (2, "B", "x", 1, "2024-01-01")])
    load([(1, "C", "x", 2, "2024-01-02")])
    result = load([(1, "C", "x", 3, "2024-01-03"), (2, "B", "x", 3, "2024-01-03")])
    selected = result.select(
        "`customer.id`",
        "`address.city`",
        f.date_format("`valid.from`", "yyyy-MM-dd HH:mm"),
        f.date_format("`valid.until`", "yyyy-MM-dd HH:mm"),
        "latest_record_flag",
    )
    assert sorted(tuple(r) for r in selected.collect()) == [
        (1, "A", JAN(1), JAN(2), False),
        (1, "C", JAN(2), OPEN, True),
        (2, "B", JAN(1), JAN(2), False),
        (2, "B", JAN(3), OPEN, True),
    ]


@pytest.mark.parametrize("source_type", SOURCE_TYPES)
def test_current_timestamp_as_snapshot_date(spark, table, source_type):
    """Spark evaluates it again in every query, but a load must use one value."""
    loader = SCD2Loader(spark)
    keys = spark.createDataFrame([(1, "A"), (2, "B")], "id int, city string")
    source = keys.withColumn("snapshot_date", f.current_timestamp())
    for _ in range(2):
        result = loader.load(source, table, "id", source_type=source_type).table
        assert result.filter("active_flag").count() == 2
        assert result.count() == 2
