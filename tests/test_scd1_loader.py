"""SCD1Loader against real local Delta tables."""
from __future__ import annotations

import pytest

from loadx import SCD1Loader
from loadx.exceptions import (
    BusinessKeysEmptyError,
    ConfigurationError,
    DataValidationError,
    EmptyDataExceptionError,
)

SCHEMA = "id int, name string, phone string"


@pytest.fixture
def loader(spark):
    return SCD1Loader(spark)


def rows(df):
    return sorted(tuple(r) for r in df.collect())


def last_merge_metrics(spark, table):
    last = spark.sql(f"DESCRIBE HISTORY {table} LIMIT 1").first()
    assert last["operation"] == "MERGE"
    return last["operationMetrics"]


def test_updates_in_place_inserts_new_keys_and_keeps_the_rest(spark, loader, table):
    first = [(1, "Alice", "111"), (2, "Bob", "222")]
    assert rows(loader.load(spark.createDataFrame(first, SCHEMA), table, "id")) == first

    second = spark.createDataFrame([(1, "Alice", "999"), (3, "Carol", "333")], SCHEMA)
    assert rows(loader.load(second, table, "id")) == [
        (1, "Alice", "999"),
        (2, "Bob", "222"),
        (3, "Carol", "333"),
    ]
    assert last_merge_metrics(spark, table)["numTargetRowsUpdated"] == "1"


def test_unchanged_rows_are_not_updated(spark, loader, table):
    source = spark.createDataFrame([(1, "Alice", None), (2, "Bob", "222")], SCHEMA)
    loader.load(source, table, "id")
    loader.load(source, table, "id")
    metrics = last_merge_metrics(spark, table)
    assert metrics["numTargetRowsUpdated"] == "0"
    assert metrics["numTargetRowsInserted"] == "0"


def test_changes_to_and_from_null_are_applied(spark, loader, table):
    before = [(1, "Alice", None), (2, "Bob", "222")]
    after = [(1, "Alice", "111"), (2, "Bob", None)]
    loader.load(spark.createDataFrame(before, SCHEMA), table, "id")
    result = loader.load(spark.createDataFrame(after, SCHEMA), table, "id")
    assert {r["id"]: r["phone"] for r in result.collect()} == {1: "111", 2: None}


def test_composite_keys_with_special_names_and_reordered_columns(spark, loader, table):
    first = spark.createDataFrame(
        [("EU", 1, "a"), ("US", 1, "b")], "row_count string, `item-no` int, v string"
    )
    keys = ["row_count", "item-no"]
    loader.load(first, table, keys)
    second = spark.createDataFrame(
        [("c", 1, "EU")], "v string, `item-no` int, row_count string"
    )
    assert rows(loader.load(second, table, keys)) == [("EU", 1, "c"), ("US", 1, "b")]


def test_table_with_only_key_columns(spark, loader, table):
    loader.load(spark.createDataFrame([(1,)], "id int"), table, "id")
    result = loader.load(spark.createDataFrame([(1,), (2,)], "id int"), table, "id")
    assert rows(result) == [(1,), (2,)]


def test_exact_duplicates_are_collapsed(spark, loader, table):
    source = spark.createDataFrame([(1, "Alice", "111")] * 2, SCHEMA)
    loader.load(source, table, "id")
    assert rows(loader.load(source, table, "id")) == [(1, "Alice", "111")]


@pytest.mark.parametrize(
    ("data", "keys", "error", "message"),
    [
        ([], "id", EmptyDataExceptionError, "scd1"),
        ([(1, "A", "1")], [], BusinessKeysEmptyError, "business_keys"),
        ([(1, "A", "1")], "nope", DataValidationError, "Missing required"),
        ([(None, "A", "1")], "id", DataValidationError, "null value"),
        ([(1, "A", "1"), (1, "A", "2")], "id", DataValidationError, "different rows"),
    ],
)
def test_invalid_source_is_rejected(spark, loader, table, data, keys, error, message):
    with pytest.raises(error, match=message):
        loader.load(spark.createDataFrame(data, SCHEMA), table, keys)
    assert not spark.catalog.tableExists(table)


def test_map_columns_are_rejected(spark, loader, table):
    source = spark.createDataFrame(
        [(1, [{"a": 1}])], "id int, tags array<map<string,int>>"
    )
    with pytest.raises(DataValidationError, match="Map columns"):
        loader.load(source, table, "id")


@pytest.mark.parametrize("schema", ["id int, name string", f"{SCHEMA}, extra string"])
def test_different_columns_are_rejected(spark, loader, table, schema):
    loader.load(spark.createDataFrame([(1, "A", "1")], SCHEMA), table, "id")
    source = spark.createDataFrame(
        [(1, "B", "2", "x")[: schema.count(",") + 1]], schema
    )
    with pytest.raises(DataValidationError, match="columns differ"):
        loader.load(source, table, "id")
    assert rows(spark.table(table)) == [(1, "A", "1")]


def test_duplicate_target_keys_are_rejected(spark, loader, table):
    source = spark.createDataFrame([(1, "A", "1")], SCHEMA)
    source.union(source).write.format("delta").saveAsTable(table)
    with pytest.raises(DataValidationError, match="Target has more than one row"):
        loader.load(source, table, "id")


def test_invalid_table_name_is_rejected(spark, loader):
    with pytest.raises(ConfigurationError):
        loader.load(spark.createDataFrame([(1, "A", "1")], SCHEMA), "a..b", "id")


def test_values_of_another_type_are_not_written_as_null(spark, loader, table):
    loader.load(spark.createDataFrame([(1, 5)], "id int, amount int"), table, "id")
    source = spark.createDataFrame([(1, "abc")], "id int, amount string")
    with pytest.raises(Exception, match=r"(?i)cast"):
        loader.load(source, table, "id")
    assert rows(spark.table(table)) == [(1, 5)]
