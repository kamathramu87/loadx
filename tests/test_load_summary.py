from __future__ import annotations

import logging

import pytest
from pyspark.sql import SparkSession

import loadx
from loadx import AppendLoader, CDCLoader, OverwriteLoader, SCD1Loader, SCD2Loader
from loadx.utils.writes import USER_METADATA_CONFIG

SCHEMA = "id int, v string"


def frame(spark, *rows):
    return spark.createDataFrame(list(rows), SCHEMA)


def dated(spark, day, *rows):
    data = [(*row, f"2024-01-{day:02}") for row in rows]
    return spark.createDataFrame(data, f"{SCHEMA}, snapshot_date string")


def counts(summary):
    return summary.rows_inserted, summary.rows_updated, summary.rows_deleted


def latest_version(spark, table):
    return spark.sql(f"DESCRIBE HISTORY {table} LIMIT 1").first().version


def test_summary_describes_the_load(spark, table, caplog):
    caplog.set_level(logging.INFO, logger="loadx")
    summary = AppendLoader(spark).load(frame(spark, (1, "a"), (2, "b")), table)
    assert summary.table_name == table
    assert summary.version == 0
    assert summary.duration_seconds > 0
    assert summary.table.count() == 2
    assert "DataFrame" not in repr(summary)
    assert f"rows_inserted={summary.rows_inserted}" in caplog.text


def test_append(spark, table):
    loader = AppendLoader(spark)
    assert counts(loader.load(frame(spark, (1, "a"), (2, "b")), table)) == (2, 0, 0)
    second = loader.load(frame(spark, (3, "c")), table)
    assert counts(second) == (1, 0, 0)
    assert second.version == latest_version(spark, table)
    assert counts(loader.load(frame(spark), table)) == (0, 0, 0)


def test_empty_first_load(spark, table):
    assert counts(AppendLoader(spark).load(frame(spark), table)) == (0, 0, 0)


def test_overwrite(spark, table):
    loader = OverwriteLoader(spark)
    rows = [(1, "a"), (2, "b"), (3, "c")]
    assert counts(loader.load(frame(spark, *rows), table)) == (3, 0, 0)
    # The kept rows share a file with the replaced one
    part = loader.load(frame(spark, (1, "x"), (1, "y")), table, replace_where="id = 1")
    assert counts(part) == (2, 0, 1)
    assert part.version == latest_version(spark, table)
    inserted, updated, deleted = counts(loader.load(frame(spark, (9, "z")), table))
    assert (inserted, updated) == (1, 0)
    assert deleted in (None, 4)  # Not every Delta version reports it


def test_overwrite_partitions(spark, table):
    rows = frame(spark, (1, "a"), (1, "b"), (2, "c"))
    rows.write.format("delta").partitionBy("id").saveAsTable(table)
    summary = OverwriteLoader(spark).load(
        frame(spark, (1, "z")), table, replace_where="id = 1"
    )
    assert counts(summary) == (1, 0, 2)


def test_scd1(spark, table):
    loader = SCD1Loader(spark)
    first = [(1, "a"), (2, "b")]
    assert counts(loader.load(frame(spark, *first), table, "id")) == (2, 0, 0)
    second = frame(spark, (1, "a"), (2, "x"), (3, "c"))
    assert counts(loader.load(second, table, "id")) == (1, 1, 0)
    assert counts(loader.load(second, table, "id")) == (0, 0, 0)


def test_scd2(spark, table):
    loader = SCD2Loader(spark)
    first = dated(spark, 1, (1, "a"), (2, "b"), (3, "c"))
    assert counts(loader.load(first, table, "id")) == (3, 0, 0)
    # Key 1 changes, key 2 disappears, key 3 stays and key 4 is new
    second = dated(spark, 2, (1, "x"), (3, "c"), (4, "d"))
    assert counts(loader.load(second, table, "id")) == (2, 2, 0)
    # Only the snapshot date is recorded, so the last write is an older load's
    third = dated(spark, 3, (1, "x"), (3, "c"), (4, "d"))
    assert counts(loader.load(third, table, "id")) == (0, 0, 0)


@pytest.mark.parametrize(
    ("method", "expected"), [("load_scd1", (1, 1, 1)), ("load_scd2", (2, 2, 0))]
)
def test_change_feed(spark, table, method, expected):
    load = getattr(CDCLoader(spark), method)
    day1, day2 = "2024-01-01", "2024-01-02"

    def batch(*rows):
        schema = "id int, v string, seq string, op string"
        return spark.createDataFrame(list(rows), schema)

    first = batch((1, "a", day1, "I"), (2, "b", day1, "I"))
    assert counts(load(first, table, "id", "seq")) == (2, 0, 0)
    second = batch((1, "x", day2, "U"), (2, "b", day2, "D"), (3, "c", day2, "I"))
    assert counts(load(second, table, "id", "seq")) == expected
    assert counts(load(second, table, "id", "seq")) == (0, 0, 0)


def test_decorated_table(spark, table):
    @loadx.table(name=table, write_strategy="scd1", primary_key="id")
    def dim(value):
        return frame(spark, (1, value))

    assert counts(dim.load("a")) == (1, 0, 0)
    summary = dim.load("b")
    assert counts(summary) == (0, 1, 0)
    assert summary.table.collect() == [(1, "b")]


def test_write_of_another_load_is_not_counted(spark, table, monkeypatch):
    loader = AppendLoader(spark)
    loader.load(frame(spark, (1, "a")), table)
    save = type(frame(spark).write).saveAsTable

    def save_then_append(writer, name):
        save(writer, name)
        spark.sql(f"INSERT INTO {name} VALUES (7, 'x'), (8, 'y'), (9, 'z')")

    monkeypatch.setattr(type(frame(spark).write), "saveAsTable", save_then_append)
    summary = loader.load(frame(spark, (2, "b")), table)
    assert counts(summary) == (1, 0, 0)
    assert summary.version == latest_version(spark, table) - 1


def test_own_commit_metadata_is_kept(spark, table):
    loader = AppendLoader(spark)
    loader.load(frame(spark, (1, "a")), table)
    spark.conf.set(USER_METADATA_CONFIG, "job 42")
    try:
        summary = loader.load(frame(spark, (2, "b")), table)
    finally:
        spark.conf.unset(USER_METADATA_CONFIG)
    assert counts(summary) == (None, 0, 0)
    newest = spark.sql(f"DESCRIBE HISTORY {table} LIMIT 1").first()
    assert newest.userMetadata == "job 42"


def test_metadata_of_the_source_session_is_kept(spark, table):
    loader = AppendLoader(spark)
    loader.load(frame(spark, (1, "a")), table)
    other = spark.newSession()
    other.conf.set(USER_METADATA_CONFIG, "job 43")
    assert counts(loader.load(frame(other, (2, "b")), table)) == (None, 0, 0)
    newest = spark.sql(f"DESCRIBE HISTORY {table} LIMIT 1").first()
    assert newest.userMetadata == "job 43"


@pytest.mark.parametrize(
    ("error", "expected"), [("[CONFIG_NOT_AVAILABLE] x", 1), ("denied", None)]
)
def test_unreadable_setting(spark, table, monkeypatch, error, expected):
    loader = AppendLoader(spark)
    loader.load(frame(spark, (1, "a")), table)
    source = frame(spark, (2, "b"))
    get = type(spark.conf).get

    def fail(conf, key, *args):
        if key == USER_METADATA_CONFIG:
            raise RuntimeError(error)
        return get(conf, key, *args)

    monkeypatch.setattr(type(spark.conf), "get", fail)
    assert loader.load(source, table).rows_inserted == expected


def test_unreadable_history_does_not_fail_the_load(spark, table, monkeypatch, caplog):
    sql = SparkSession.sql

    def deny_history(session, statement, *args, **kwargs):
        if statement.startswith("DESCRIBE HISTORY"):
            raise PermissionError("denied")
        return sql(session, statement, *args, **kwargs)

    monkeypatch.setattr(SparkSession, "sql", deny_history)
    loader = AppendLoader(spark)
    for expected_rows in (1, 2):
        summary = loader.load(frame(spark, (1, "a")), table)
        assert summary.rows_inserted is None
        assert summary.version is None
        assert summary.table.count() == expected_rows
    assert "row counts are unknown" in caplog.text
