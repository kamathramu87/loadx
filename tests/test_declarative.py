"""loadx.table: declarations, and loads against real local Delta tables."""

from __future__ import annotations

import pytest

import loadx
from loadx.exceptions import BusinessKeysEmptyError, ConfigurationError

SEQUENCE = "changed_at"


def rows(df, *columns):
    return sorted(tuple(row) for row in df.select(*columns).collect())


def people(spark, day, *values):
    return spark.createDataFrame(
        [(key, city, f"2024-01-{day:02d}") for key, city in values],
        "id int, city string, snapshot_date string",
    )


def changes(spark, *values):
    return spark.createDataFrame(
        values, "op string, id int, city string, changed_at string"
    )


def test_scd2_keeps_history(spark, table):
    @loadx.table(name=table, primary_key="id", write_strategy="scd2")
    def dim(day, *values):
        return people(spark, day, *values)

    dim.load(1, (1, "A"), (2, "B"))
    result = dim.load(2, (1, "C"), (2, "B")).table
    assert rows(result, "id", "city", "active_flag") == [
        (1, "A", False),
        (1, "C", True),
        (2, "B", True),
    ]


def test_scd1_updates_in_place_and_passes_options(spark, table):
    @loadx.table(
        name=table,
        primary_key=["id"],
        write_strategy=loadx.WriteStrategy.SCD1,
        date_column="snapshot_date",
    )
    def dim(day, city):
        return people(spark, day, (1, city))

    dim.load(2, "B")
    # Only date_column makes the older row lose.
    assert rows(dim.load(1, "A").table, "id", "city") == [(1, "B")]
    assert rows(dim.load(day=3, city="C").table, "id", "city") == [(1, "C")]


def test_overwrite_replaces_a_slice(spark, table):
    people(spark, 1, (1, "A"), (2, "B")).write.format("delta").saveAsTable(table)

    @loadx.table(name=table, write_strategy="overwrite", replace_where="id = 1")
    def slice_of_table():
        return people(spark, 2, (1, "C"))

    assert rows(slice_of_table.load().table, "id", "city") == [(1, "C"), (2, "B")]


@pytest.mark.parametrize(
    ("strategy", "expected"),
    [("cdc_scd1", [(1, "B")]), ("cdc_scd2", [(1, "A"), (1, "B"), (2, "C")])],
)
def test_change_feeds(spark, table, strategy, expected):
    @loadx.table(
        name=table,
        primary_key="id",
        write_strategy=strategy,
        sequence_columns=SEQUENCE,
    )
    def feed():
        return changes(
            spark,
            ("I", 1, "A", "2024-01-01"),
            ("I", 2, "C", "2024-01-01"),
            ("U", 1, "B", "2024-01-02"),
            ("D", 2, None, "2024-01-02"),
        )

    result = feed.load().table
    assert sorted(set(rows(result, "id", "city"))) == expected


def test_calling_the_function_writes_nothing(spark, table):
    @loadx.table(name=table, primary_key="id", write_strategy="scd1")
    def dim():
        """Employees."""
        return people(spark, 1, (1, "A"))

    assert rows(dim(), "id", "city") == [(1, "A")]
    assert not spark.catalog.tableExists(table)
    assert dim.__name__ == "dim"
    assert dim.__doc__ == "Employees."


@pytest.mark.parametrize(
    ("declaration", "message"),
    [
        ({"write_strategy": "merge"}, "Valid strategies are .*'scd1'"),
        ({"write_strategy": "scd1", "ignore_columns": ["x"]}, "ignore_columns"),
        ({"write_strategy": "scd2", "business_keys": "id"}, "business_keys"),
        ({"write_strategy": "scd2", "target_table": "t"}, "target_table"),
        ({"write_strategy": "cdc_scd1"}, r"needs these options: \['sequence_columns'"),
        ({"write_strategy": "overwrite"}, "does not use a primary_key"),
        ({"write_strategy": "scd1", "name": "a.b.c.d"}, "table identifier"),
    ],
)
def test_mistakes_are_reported_when_declaring(declaration, message):
    with pytest.raises(ConfigurationError, match=message):
        loadx.table(**{"name": "t", "primary_key": "id", **declaration})


@pytest.mark.parametrize("primary_key", [None, []])
def test_missing_primary_key_is_rejected(primary_key):
    with pytest.raises(BusinessKeysEmptyError):
        loadx.table(name="t", primary_key=primary_key, write_strategy="scd2")


def test_yield_is_rejected(spark):
    declare = loadx.table(name="t", primary_key="id", write_strategy="scd1")

    def generator():
        yield people(spark, 1, (1, "A"))

    with pytest.raises(ConfigurationError, match="return instead of yield"):
        declare(generator)


def test_function_must_return_a_dataframe():
    @loadx.table(name="t", primary_key="id", write_strategy="scd1")
    def forgot_return():
        pass

    with pytest.raises(ConfigurationError, match="got NoneType"):
        forgot_return.load()
