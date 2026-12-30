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
    assert (
        rows(loader.load(spark.createDataFrame(first, SCHEMA), table, "id").table)
        == first
    )

    second = spark.createDataFrame([(1, "Alice", "999"), (3, "Carol", "333")], SCHEMA)
    assert rows(loader.load(second, table, "id").table) == [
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
    result = loader.load(spark.createDataFrame(after, SCHEMA), table, "id").table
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
    assert rows(loader.load(second, table, keys).table) == [
        ("EU", 1, "c"),
        ("US", 1, "b"),
    ]


def test_table_with_only_key_columns(spark, loader, table):
    loader.load(spark.createDataFrame([(1,)], "id int"), table, "id")
    result = loader.load(
        spark.createDataFrame([(1,), (2,)], "id int"), table, "id"
    ).table
    assert rows(result) == [(1,), (2,)]


def test_exact_duplicates_are_collapsed(spark, loader, table):
    source = spark.createDataFrame([(1, "Alice", "111")] * 2, SCHEMA)
    loader.load(source, table, "id")
    assert rows(loader.load(source, table, "id").table) == [(1, "Alice", "111")]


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
    with pytest.raises(DataValidationError, match="'amount' is string.*'abc'"):
        loader.load(source, table, "id")
    assert rows(spark.table(table)) == [(1, 5)]


SNAPSHOT_SCHEMA = "id int, day string, name string"
SNAPSHOTS = [
    (1, "2024-01-01", "Alice"),
    (2, "2024-01-01", "Bob"),
    (1, "2024-01-02", "Alicia"),
    (1, "2024-01-10", "Alix"),
    (3, "2024-01-10", "Carol"),
]
NEWEST = [
    (1, "2024-01-10", "Alix"),
    (2, "2024-01-01", "Bob"),
    (3, "2024-01-10", "Carol"),
]


@pytest.mark.parametrize("date_type", ["string", "date", "timestamp", "timestamp_ntz"])
@pytest.mark.parametrize("order", ["together", "in order", "newest first"])
def test_snapshots_give_the_same_table_in_any_order(
    spark, loader, table, date_type, order
):
    days = sorted({day for _, day, _ in SNAPSHOTS}, reverse=order == "newest first")
    batches = [days] if order == "together" else [[day] for day in days]
    for batch in batches:
        data = [row for row in SNAPSHOTS if row[1] in batch]
        source = spark.createDataFrame(data, SNAPSHOT_SCHEMA)
        source = source.withColumn("day", source["day"].cast(date_type))
        loader.load(source, table, "id", date_column="day")

    result = spark.table(table)
    assert dict(result.dtypes)["day"] == date_type
    expected = spark.createDataFrame(NEWEST, SNAPSHOT_SCHEMA)
    expected = expected.withColumn("day", expected["day"].cast(date_type))
    assert rows(result) == rows(expected)


def test_string_dates_are_ordered_as_dates(spark, loader, table):
    def load(*data):
        source = spark.createDataFrame(data, SNAPSHOT_SCHEMA)
        return rows(loader.load(source, table, "id", date_column="day").table)

    assert load((1, "2024-1-9", "old"), (1, "2024-1-10", "new")) == [
        (1, "2024-1-10", "new")
    ]
    assert load((1, "2024-1-9", "old")) == [(1, "2024-1-10", "new")]
    assert load((1, "2024-1-11", "newer")) == [(1, "2024-1-11", "newer")]


def test_same_date_replaces_the_row_and_null_dates_are_oldest(spark, loader, table):
    stored = [(1, "2024-01-01", "typo"), (2, None, "undated")]
    loader.load(spark.createDataFrame(stored, SNAPSHOT_SCHEMA), table, "id")
    fixed = [(1, "2024-01-01", "fixed"), (2, "2020-01-01", "dated")]
    source = spark.createDataFrame(fixed, SNAPSHOT_SCHEMA)
    assert rows(loader.load(source, table, "id", date_column="day").table) == fixed
    loader.load(source, table, "id", date_column="day")
    assert last_merge_metrics(spark, table)["numTargetRowsUpdated"] == "0"


def test_date_column_with_special_name_and_composite_key(spark, loader, table):
    data = [("EU", 1, "2024-01-01", "a"), ("EU", 1, "2024-01-02", "b")]
    source = spark.createDataFrame(
        [*data, ("US", 1, "2024-01-01", "c")],
        "region string, `item-no` int, `snap.day` string, v string",
    )
    for _ in range(2):
        result = loader.load(source, table, ["region", "item-no"], "snap.day").table
        assert rows(result) == [data[1], ("US", 1, "2024-01-01", "c")]


@pytest.mark.parametrize(
    ("data", "date_column", "error", "message"),
    [
        ([(1, "2024-01-01", "A")], "id", ConfigurationError, "business key"),
        ([(1, "2024-01-01", "A")], "nope", DataValidationError, "Missing required"),
        ([(1, None, "A")], "day", DataValidationError, "null value in date_column"),
        ([(1, "soon", "A")], "day", DataValidationError, "cannot be parsed"),
        (
            [(1, "2024-01-01", "A"), (1, "2024-01-01", "B")],
            "day",
            DataValidationError,
            "newest day",
        ),
    ],
)
def test_invalid_snapshots_are_rejected(
    spark, loader, table, data, date_column, error, message
):
    source = spark.createDataFrame(data, SNAPSHOT_SCHEMA)
    with pytest.raises(error, match=message):
        loader.load(source, table, "id", date_column=date_column)
    assert not spark.catalog.tableExists(table)
