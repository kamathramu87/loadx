"""add_new_columns against real local Delta tables."""

from __future__ import annotations

import pyspark.sql.functions as f
import pytest

from loadx import CDCLoader, OverwriteLoader, SCD1Loader, SCD2ColumnNames, SCD2Loader
from loadx.exceptions import DataValidationError

BASE = "id int, city string, snapshot_date string"


def snapshot(spark, day, rows, extra=""):
    return spark.createDataFrame(
        [(key, city, f"2024-01-{day:02d}", *more) for key, city, *more in rows],
        BASE + extra,
    )


def versions(df, *columns):
    names = ("id", "city", *columns, "active_flag")
    return sorted((tuple(r[n] for n in names) for r in df.collect()), key=repr)


@pytest.mark.parametrize("latest_flag", [False, True])
def test_scd2_starts_versions_only_for_keys_with_a_value(spark, table, latest_flag):
    loader = SCD2Loader(spark)
    options = {"enable_latest_record_flag": latest_flag, "add_new_columns": True}
    loader.load(snapshot(spark, 1, [(1, "A"), (2, "B"), (3, "C")]), table, "id")
    if latest_flag:
        spark.sql(f"DROP TABLE {table}")
        loader.load(
            snapshot(spark, 1, [(1, "A"), (2, "B"), (3, "C")]), table, "id", **options
        )
    day2 = snapshot(spark, 2, [(1, "A", "x"), (2, "B", None)], ", tier string")
    result = loader.load(day2, table, "id", **options).table
    expected = [
        (1, "A", None, False),
        (1, "A", "x", True),
        (2, "B", None, True),
        (3, "C", None, False),
    ]
    assert versions(result, "tier") == sorted(expected, key=repr)
    # The same snapshot again, and a later one without changes, write nothing.
    loader.load(day2, table, "id", **options)
    day3 = snapshot(spark, 3, [(1, "A", "x"), (2, "B", None)], ", tier string")
    result = loader.load(day3, table, "id", **options).table
    assert versions(result, "tier") == sorted(expected, key=repr)


def test_scd2_ignored_new_column_starts_no_version(spark, table):
    loader = SCD2Loader(spark)
    loader.load(snapshot(spark, 1, [(1, "A")]), table, "id")
    day2 = snapshot(spark, 2, [(1, "A", 5), (2, "B", 6)], ", batch long")
    result = loader.load(
        day2, table, "id", ignore_columns=["batch"], add_new_columns=True
    ).table
    assert versions(result, "batch") == [(1, "A", None, True), (2, "B", 6, True)]


def test_scd2_optional_snapshot_date_and_left_out_columns_are_not_added(spark, table):
    loader = SCD2Loader(spark)
    names = SCD2ColumnNames(valid_from="start", valid_until="end")
    first = loader.transform(snapshot(spark, 1, [(1, "A")]), "id", scd_columns=names)
    first.drop("snapshot_date", "upsert_flag").write.format("delta").saveAsTable(table)
    result = loader.load(
        snapshot(spark, 2, [(1, "A", "x", "y")], ", tier string, secret string"),
        table,
        "id",
        scd_columns=names,
        non_copy_fields=["secret"],
        add_new_columns=True,
    ).table
    assert versions(result, "tier") == [(1, "A", "x", True), (1, "A", None, False)]
    assert not {"snapshot_date", "secret"} & set(result.columns)


def test_scd2_empty_target(spark, table):
    loader = SCD2Loader(spark)
    loader.load(snapshot(spark, 1, [(1, "A")]), table, "id")
    spark.sql(f"DELETE FROM {table}")
    day2 = snapshot(spark, 2, [(1, "A", "x")], ", tier string")
    result = loader.load(day2, table, "id", add_new_columns=True).table
    assert versions(result, "tier") == [(1, "A", "x", True)]


def test_rejected_load_leaves_the_table_as_it_was(spark, table):
    loader = SCD2Loader(spark)
    loader.load(snapshot(spark, 1, [(1, "A")]), table, "id")
    before = spark.table(table).columns
    extra = ", tier string"
    conflicting = snapshot(spark, 2, [(1, "A", "x"), (1, "A", "y")], extra)
    with pytest.raises(DataValidationError, match="conflicting rows"):
        loader.load(conflicting, table, "id", add_new_columns=True)
    # The option is off by default.
    with pytest.raises(DataValidationError, match="missing columns"):
        loader.load(snapshot(spark, 2, [(1, "A", "x")], extra), table, "id")
    # Columns are added but never removed.
    with pytest.raises(DataValidationError, match="tier|city"):
        loader.load(
            snapshot(spark, 2, [(1, "A", "x")], extra).drop("city"),
            table,
            "id",
            add_new_columns=True,
        )
    assert spark.table(table).columns == before


def test_column_that_differs_only_in_case_or_has_no_type(spark, table):
    loader = SCD1Loader(spark)
    source = spark.createDataFrame([(1, "A")], "id int, city string")
    loader.load(source, table, "id")
    with pytest.raises(DataValidationError, match="only in case"):
        loader.load(
            source.withColumnRenamed("city", "City"), table, "id", add_new_columns=True
        )
    with pytest.raises(DataValidationError, match="untyped nulls"):
        loader.load(
            source.withColumn("tier", f.lit(None)), table, "id", add_new_columns=True
        )


def test_scd1_adds_nested_and_decimal_columns(spark, table):
    loader = SCD1Loader(spark)
    loader.load(
        spark.createDataFrame([(1, "A"), (2, "B")], "id int, city string"), table, "id"
    )
    source = spark.sql(
        "SELECT 1 AS id, 'A' AS city, CAST(1.5 AS DECIMAL(10, 2)) AS amount, "
        "array(named_struct('zip', '1000', 'from', 2)) AS places"
    )
    result = loader.load(source, table, "id", add_new_columns=True).table
    assert dict(result.dtypes)["amount"] == "decimal(10,2)"
    assert dict(result.dtypes)["places"] == "array<struct<zip:string,from:int>>"
    rows = {r.id: r for r in result.collect()}
    assert rows[1].places[0].zip == "1000"
    assert (rows[2].city, rows[2].amount, rows[2].places) == ("B", None, None)


def test_scd1_can_start_using_a_date_column(spark, table):
    loader = SCD1Loader(spark)
    loader.load(spark.createDataFrame([(1, "A")], "id int, city string"), table, "id")
    result = loader.load(
        snapshot(spark, 2, [(1, "B")]),
        table,
        "id",
        date_column="snapshot_date",
        add_new_columns=True,
    ).table
    assert [tuple(r) for r in result.collect()] == [(1, "B", "2024-01-02")]


@pytest.mark.parametrize("replace_where", [None, "id = 1"])
def test_overwrite(spark, table, replace_where):
    loader = OverwriteLoader(spark)
    loader.load(
        spark.createDataFrame([(1, "A"), (2, "B")], "id int, city string"), table
    )
    source = spark.createDataFrame([("x", 1, "C")], "tier string, id int, city string")
    with pytest.raises(DataValidationError, match="columns differ"):
        loader.load(source, table, replace_where=replace_where)
    result = loader.load(
        source, table, replace_where=replace_where, add_new_columns=True
    ).table
    kept = [(2, "B", None)] if replace_where else []
    assert sorted(tuple(r) for r in result.collect()) == [(1, "C", "x"), *kept]


def test_cdc(spark, table):
    loader = CDCLoader(spark)
    base = "op string, id int, city string, changed_at string"
    first = spark.createDataFrame(
        [("I", 1, "A", "2024-01-01"), ("I", 2, "B", "2024-01-01")], base
    )
    second = spark.createDataFrame(
        [("U", 1, "A", "2024-01-02", "x"), ("D", 2, None, "2024-01-02", None)],
        base + ", tier string",
    )
    current = f"{table}_current"
    try:
        for batch in (first, second, second):
            rows = loader.load_scd1(
                batch, current, "id", "changed_at", add_new_columns=True
            ).table
            history = loader.load_scd2(
                batch, table, "id", "changed_at", add_new_columns=True
            ).table
        assert [tuple(r) for r in rows.collect()] == [(1, "A", "2024-01-02", "x")]
        assert versions(history, "tier") == sorted(
            [(1, "A", None, False), (1, "A", "x", True), (2, "B", None, False)],
            key=repr,
        )
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {current}")
