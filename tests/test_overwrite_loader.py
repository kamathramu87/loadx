"""OverwriteLoader against real local Delta tables."""

from __future__ import annotations

import pytest

from loadx import OverwriteLoader
from loadx.exceptions import (
    ConfigurationError,
    DataValidationError,
    EmptyDataExceptionError,
)

SCHEMA = "day date, region string, amount int"


@pytest.fixture
def loader(spark):
    return OverwriteLoader(spark)


def frame(spark, data, schema="day string, region string, amount int"):
    return spark.createDataFrame(data, schema).selectExpr(
        "cast(day as date) day", "region", "amount"
    )


def rows(df):
    selected = df.selectExpr("cast(day as string)", "region", "amount")
    return sorted(tuple(r) for r in selected.collect())


OLD = [("2026-01-01", "EU", 1), ("2026-01-02", "EU", 2), ("2026-01-02", "US", 3)]


def test_replaces_the_whole_table(spark, loader, table):
    assert rows(loader.load(frame(spark, OLD), table).table) == OLD
    new = [("2026-01-03", "UK", 9)]
    assert rows(loader.load(frame(spark, new), table).table) == new


@pytest.mark.parametrize("partitioning", ["", "PARTITIONED BY (day)"])
def test_replaces_only_the_chosen_date(spark, loader, table, partitioning):
    spark.sql(f"CREATE TABLE {table} ({SCHEMA}) USING delta {partitioning}")
    loader.load(frame(spark, OLD), table)
    new = [("2026-01-02", "UK", 7)]
    condition = "day = '2026-01-02'"
    for _ in range(2):  # Reloading the same slice must not add rows.
        result = loader.load(frame(spark, new), table, replace_where=condition).table
        assert rows(result) == [OLD[0], *new]


def test_full_overwrite_keeps_partitioning_and_properties(spark, loader, table):
    spark.sql(
        f"CREATE TABLE {table} ({SCHEMA}) USING delta PARTITIONED BY (day) "
        "TBLPROPERTIES ('owner_team' = 'finance')"
    )
    loader.load(frame(spark, OLD), table)
    detail = spark.sql(f"DESCRIBE DETAIL {table}").first()
    assert detail["partitionColumns"] == ["day"]
    assert detail["properties"]["owner_team"] == "finance"


def test_columns_are_matched_by_name(spark, loader, table):
    loader.load(frame(spark, OLD), table)
    reordered = frame(spark, OLD[:1]).select("amount", "region", "day")
    assert rows(loader.load(reordered, table).table) == OLD[:1]


def test_source_can_read_the_table_it_replaces(spark, loader, table):
    loader.load(frame(spark, OLD), table)
    result = loader.load(spark.table(table).filter("region = 'EU'"), table).table
    assert rows(result) == OLD[:2]


def test_duplicate_rows_are_kept(spark, loader, table):
    assert rows(loader.load(frame(spark, OLD[:1] * 2), table).table) == OLD[:1] * 2


@pytest.mark.parametrize("table_exists", [True, False])
@pytest.mark.parametrize("region", ["US", None])
def test_rows_outside_the_condition_are_rejected(
    spark, loader, table, table_exists, region
):
    if table_exists:
        loader.load(frame(spark, OLD), table)
    source = frame(spark, [("2026-01-01", "EU", 5), ("2026-01-01", region, 6)])
    with pytest.raises(DataValidationError, match="do not match replace_where"):
        loader.load(source, table, replace_where="region = 'EU'")
    assert spark.catalog.tableExists(table) == table_exists
    if table_exists:
        assert rows(spark.table(table)) == OLD


def test_empty_source_and_blank_condition_leave_the_table_alone(spark, loader, table):
    loader.load(frame(spark, OLD), table)
    with pytest.raises(EmptyDataExceptionError, match="overwrite"):
        loader.load(frame(spark, []), table)
    with pytest.raises(ConfigurationError, match="blank"):
        loader.load(frame(spark, OLD[:1]), table, replace_where=" ")
    assert rows(spark.table(table)) == OLD


def test_different_columns_are_rejected(spark, loader, table):
    loader.load(frame(spark, OLD), table)
    with pytest.raises(DataValidationError, match=r"Missing in source: \['amount'\]"):
        loader.load(frame(spark, OLD).drop("amount"), table)
    assert rows(spark.table(table)) == OLD


@pytest.mark.parametrize("condition", [None, "day >= '2026-01-02'"])
def test_dynamic_partition_mode_does_not_change_what_is_replaced(
    spark, loader, table, condition
):
    spark.sql(f"CREATE TABLE {table} ({SCHEMA}) USING delta PARTITIONED BY (day)")
    loader.load(frame(spark, [*OLD, ("2026-01-03", "EU", 4)]), table)
    new = [("2026-01-02", "UK", 7)]
    setting = "spark.sql.sources.partitionOverwriteMode"
    spark.conf.set(setting, "dynamic")
    try:
        result = loader.load(frame(spark, new), table, replace_where=condition).table
    finally:
        spark.conf.unset(setting)
    assert rows(result) == (new if condition is None else [OLD[0], *new])


def test_values_of_another_type_are_not_written_as_null(spark, loader, table):
    loader.load(frame(spark, OLD), table)
    source = frame(spark, OLD[:1]).selectExpr("day", "region", "'abc' AS amount")
    with pytest.raises(Exception, match=r"(?i)cast|merge|incompatible"):
        loader.load(source, table)
    assert rows(spark.table(table)) == OLD
