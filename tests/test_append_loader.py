"""AppendLoader against real local Delta tables."""

from __future__ import annotations

import pytest

import loadx
from loadx import AppendLoader
from loadx.exceptions import ConfigurationError, DataValidationError

FIRST = [(1, "click"), (2, "view")]


@pytest.fixture
def loader(spark):
    return AppendLoader(spark)


def events(spark, *rows):
    return spark.createDataFrame(list(rows), "id int, kind string")


def rows(df):
    return sorted((tuple(row) for row in df.collect()), key=repr)


def test_adds_rows_and_keeps_existing_ones(spark, loader, table):
    assert rows(loader.load(events(spark, *FIRST), table).table) == FIRST
    # Same id as a stored row, and a duplicate within the source.
    new = [(1, "buy"), (3, "view"), (3, "view")]
    assert rows(loader.load(events(spark, *new), table).table) == sorted([*FIRST, *new])


def test_repeated_load_adds_the_rows_again(spark, loader, table):
    for _ in range(2):
        result = loader.load(events(spark, *FIRST), table).table
    assert rows(result) == sorted(FIRST * 2)


def test_columns_are_matched_by_name(spark, loader, table):
    names = "first string, second string"
    loader.load(spark.createDataFrame([("a", "b")], names), table)
    # Both are strings, so matching by position would swap them silently.
    source = spark.createDataFrame([("c", "d")], names).select("second", "first")
    assert rows(loader.load(source, table).table) == [("a", "b"), ("c", "d")]


def test_empty_source_adds_nothing(spark, loader, table):
    assert rows(loader.load(events(spark), table).table) == []
    loader.load(events(spark, *FIRST), table)
    assert rows(loader.load(events(spark), table).table) == FIRST


def test_source_can_read_the_table_it_adds_to(spark, loader, table):
    loader.load(events(spark, *FIRST), table)
    source = spark.table(table).selectExpr("id + 10 AS id", "kind")
    expected = [*FIRST, (11, "click"), (12, "view")]
    assert rows(loader.load(source, table).table) == sorted(expected, key=repr)


def test_keeps_partitioning(spark, loader, table):
    spark.sql(
        f"CREATE TABLE {table} (id int, kind string) USING delta PARTITIONED BY (kind)"
    )
    assert rows(loader.load(events(spark, *FIRST), table).table) == FIRST
    detail = spark.sql(f"DESCRIBE DETAIL {table}").first()
    assert detail["partitionColumns"] == ["kind"]


def test_new_columns_are_added_only_when_asked(spark, loader, table):
    loader.load(events(spark, *FIRST), table)
    source = spark.createDataFrame([("x", 3, "buy")], "tag string, id int, kind string")
    with pytest.raises(DataValidationError, match=r"Missing in target: \['tag'\]"):
        loader.load(source, table)
    assert rows(spark.table(table)) == FIRST
    result = loader.load(source, table, add_new_columns=True).table
    assert rows(result) == [(1, "click", None), (2, "view", None), (3, "buy", "x")]


@pytest.mark.parametrize("add_new_columns", [False, True])
def test_missing_source_column_is_rejected(spark, loader, table, add_new_columns):
    loader.load(events(spark, *FIRST), table)
    source = events(spark, *FIRST).drop("kind")
    with pytest.raises(DataValidationError, match=r"Missing in source: \['kind'\]"):
        loader.load(source, table, add_new_columns=add_new_columns)
    assert rows(spark.table(table)) == FIRST


def test_values_of_another_type_are_not_written_as_null(spark, loader, table):
    loader.load(events(spark, *FIRST), table)
    source = spark.sql("SELECT 'abc' AS id, 'click' AS kind")
    with pytest.raises(Exception, match=r"(?i)cast|merge|incompatible"):
        loader.load(source, table)
    assert rows(spark.table(table)) == FIRST


def test_invalid_table_name_is_rejected(spark, loader):
    with pytest.raises(ConfigurationError, match="table identifier"):
        loader.load(events(spark, *FIRST), "a.b.c.d")


def test_declared_with_loadx_table(spark, table):
    @loadx.table(name=table, write_strategy="append")
    def log(*values):
        return events(spark, *values)

    log.load(FIRST[0])
    assert rows(log.load(FIRST[1]).table) == FIRST
    with pytest.raises(ConfigurationError, match="does not use a primary_key"):
        loadx.table(name=table, write_strategy="append", primary_key="id")
