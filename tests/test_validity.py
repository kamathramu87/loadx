"""validity_type and validity_end against real local Delta tables."""

from __future__ import annotations

from datetime import datetime

import pytest

from loadx import CDCLoader, SCD2Loader, ValidityType
from loadx.exceptions import (
    ConfigurationError,
    DataValidationError,
    OldDataExceptionError,
)

DATE = {"validity_type": "date"}
INCLUSIVE = {"validity_end": "inclusive"}
DATE_INCLUSIVE = {**DATE, **INCLUSIVE}
OPEN = "9999-12-31"
MODES = {
    "timestamps": {},
    "timestamps_with_inclusive_end": INCLUSIVE,
    "dates": DATE,
    "dates_with_inclusive_end": DATE_INCLUSIVE,
}
all_modes = pytest.mark.parametrize("options", MODES.values(), ids=MODES)


def snapshot(spark, date, *rows):
    return spark.createDataFrame(
        [(key, city, date) for key, city in rows],
        "id int, city string, snapshot_date string",
    )


def changes(spark, *rows):
    return spark.createDataFrame(rows, "op string, id int, city string, at string")


def history(df):
    """Rows as (id, city, valid_from, valid_until), with midnight left out."""
    rows = df.selectExpr(
        "id", "city", "string(valid_from) AS start", "string(valid_until) AS end"
    ).collect()
    return sorted(
        (r["id"], r["city"], *(str(r[c]).replace(" 00:00:00", "") for c in (2, 3)))
        for r in rows
    )


@pytest.mark.parametrize(
    ("options", "end", "column_type"),
    [
        ({}, "2024-03-01", "timestamp"),
        (INCLUSIVE, "2024-02-29 23:59:59", "timestamp"),
        (DATE, "2024-03-01", "date"),
        ({"validity_type": ValidityType.DATE, **INCLUSIVE}, "2024-02-29", "date"),
    ],
)
def test_end_of_a_changed_and_a_deleted_version(
    spark, table, options, end, column_type
):
    loader = SCD2Loader(spark)
    first = snapshot(spark, "2024-02-01", (1, "A"), (2, "B"))
    loader.load(first, table, "id", **options)
    second = snapshot(spark, "2024-03-01", (1, "C"))
    result = loader.load(second, table, "id", **options).table
    expected = [
        (1, "A", "2024-02-01", end),
        (1, "C", "2024-03-01", OPEN),
        (2, "B", "2024-02-01", end),
    ]
    assert history(result) == expected
    types = dict(result.dtypes)
    assert (types["valid_from"], types["valid_until"]) == (column_type, column_type)
    # Repeating the load changes nothing, and one call gives the same history.
    assert history(loader.load(second, table, "id", **options).table) == expected
    at_once = loader.transform(first.union(second), "id", **options)
    assert history(at_once) == expected


def test_times_of_day_with_inclusive_end(spark, table):
    loader = SCD2Loader(spark)
    for time, city in (("10:00:00", "A"), ("10:00:01", "B"), ("14:30:15", "C")):
        df = snapshot(spark, f"2024-01-01 {time}", (1, city))
        loader.load(df, table, "id", **INCLUSIVE)
    assert history(spark.table(table)) == [
        (1, "A", "2024-01-01 10:00:00", "2024-01-01 10:00:00"),
        (1, "B", "2024-01-01 10:00:01", "2024-01-01 14:30:14"),
        (1, "C", "2024-01-01 14:30:15", OPEN),
    ]


@all_modes
def test_key_that_reappears_moves_the_latest_flag(spark, table, options):
    options = {**options, "enable_latest_record_flag": True}
    loader = SCD2Loader(spark)
    loader.load(
        snapshot(spark, "2024-01-01", (1, "A"), (2, "B")), table, "id", **options
    )
    loader.load(snapshot(spark, "2024-01-05", (1, "A")), table, "id", **options)
    before = history(spark.table(table).filter("id = 2"))
    result = loader.load(
        snapshot(spark, "2024-01-06", (1, "A"), (2, "B")), table, "id", **options
    ).table.filter("id = 2")
    assert history(result.filter("NOT latest_record_flag")) == before
    assert history(result.filter("latest_record_flag")) == [
        (2, "B", "2024-01-06", OPEN)
    ]


@all_modes
def test_late_snapshot_is_found_from_the_closed_versions(spark, options):
    """The deletion on day 5 must count, although the stored end may be day 4."""
    loader = SCD2Loader(spark)
    source = snapshot(spark, "2024-01-01", (1, "A"), (2, "B")).union(
        snapshot(spark, "2024-01-05", (1, "A"))
    )
    target = loader.transform(source, "id", **options).drop("upsert_flag")
    with pytest.raises(OldDataExceptionError, match="2024-01-05"):
        loader.transform(
            snapshot(spark, "2024-01-04", (1, "A")), "id", df_tgt=target, **options
        )


@pytest.mark.parametrize("end", [None, datetime.max, datetime(2999, 1, 1)])
def test_open_end_dates_with_date_columns(spark, table, end):
    options = {**DATE_INCLUSIVE, "open_end_date": end}
    loader = SCD2Loader(spark)
    loader.load(
        snapshot(spark, "2024-01-01", (1, "A"), (2, "B")), table, "id", **options
    )
    result = loader.load(
        snapshot(spark, "2024-01-02", (1, "C"), (2, "B")), table, "id", **options
    ).table
    stored = "None" if end is None else str(end.date())
    assert history(result) == [
        (1, "A", "2024-01-01", "2024-01-01"),
        (1, "C", "2024-01-02", stored),
        (2, "B", "2024-01-01", stored),
    ]


@pytest.mark.parametrize(
    ("options", "date", "message"),
    [
        (DATE, "2024-01-01 10:00:00", "has a time of day"),
        (DATE_INCLUSIVE, "2024-01-01 10:00:00", "has a time of day"),
        (INCLUSIVE, "2024-01-01 10:00:00.5", "has fractions of a second"),
    ],
)
def test_too_precise_dates_are_rejected(spark, table, options, date, message):
    with pytest.raises(DataValidationError, match=message):
        SCD2Loader(spark).load(snapshot(spark, date, (1, "A")), table, "id", **options)
    with pytest.raises(DataValidationError, match=message):
        CDCLoader(spark).load_scd2(
            changes(spark, ("c", 1, "A", date)), table, "id", "at", **options
        )
    assert not spark.catalog.tableExists(table)


@pytest.mark.parametrize(
    ("first", "second"),
    [
        ({}, INCLUSIVE),
        (INCLUSIVE, {}),
        ({}, DATE),
        (DATE, INCLUSIVE),
        (DATE, DATE_INCLUSIVE),
        (DATE_INCLUSIVE, DATE),
        (DATE_INCLUSIVE, {}),
        (DATE_INCLUSIVE, INCLUSIVE),
    ],
)
def test_changing_the_setting_of_a_table_is_rejected(spark, table, first, second):
    loader = SCD2Loader(spark)
    source = snapshot(spark, "2024-01-01", (1, "A")).union(
        snapshot(spark, "2024-01-02", (1, "B"))
    )
    loader.load(source, table, "id", **first)
    before = history(spark.table(table))
    batch = snapshot(spark, "2024-01-03", (1, "C"))
    with pytest.raises(DataValidationError, match="validity_"):
        loader.load(batch, table, "id", **second)
    with pytest.raises(DataValidationError, match="validity_"):
        CDCLoader(spark).load_scd2(
            batch.selectExpr("'u' AS op", "*"), table, "id", "snapshot_date", **second
        )
    assert history(spark.table(table)) == before


def test_date_target_with_default_options_keeps_working_for_whole_dates(spark, table):
    """As before validity_type existed; only a lost time of day is an error."""
    loader = SCD2Loader(spark)
    loader.load(snapshot(spark, "2024-01-01", (1, "A")), table, "id", **DATE)
    result = loader.load(snapshot(spark, "2024-01-02", (1, "B")), table, "id").table
    assert history(result) == [
        (1, "A", "2024-01-01", "2024-01-02"),
        (1, "B", "2024-01-02", OPEN),
    ]
    late = snapshot(spark, "2024-01-03 10:00:00", (1, "C"))
    with pytest.raises(DataValidationError, match="has a time of day"):
        loader.load(late, table, "id")
    with pytest.raises(DataValidationError, match="has a time of day"):
        CDCLoader(spark).load_scd2(
            late.selectExpr("'u' AS op", "*"), table, "id", "snapshot_date"
        )


def test_one_day_gap_after_unknown_deletion_is_not_an_error(spark):
    """Without delete_flag, transform() cannot tell a deletion from a replacement."""
    loader = SCD2Loader(spark)
    source = snapshot(spark, "2024-01-01", (1, "A"), (2, "B")).union(
        snapshot(spark, "2024-01-04", (2, "B"))
    )
    source = source.union(snapshot(spark, "2024-01-05", (1, "A"), (2, "B")))
    target = loader.transform(source, "id", **DATE).drop("upsert_flag", "delete_flag")
    changes = loader.transform(
        snapshot(spark, "2024-01-06", (1, "A"), (2, "B")), "id", df_tgt=target, **DATE
    )
    assert changes.isEmpty()


def test_timestamp_type_ignores_the_session_preference(spark):
    spark.conf.set("spark.sql.timestampType", "TIMESTAMP_NTZ")
    try:
        result = SCD2Loader(spark).transform(
            snapshot(spark, "2024-01-01", (1, "A")), "id", **INCLUSIVE
        )
    finally:
        spark.conf.unset("spark.sql.timestampType")
    assert dict(result.dtypes)["valid_from"] == "timestamp"
    assert dict(result.dtypes)["valid_until"] == "timestamp"


@pytest.mark.parametrize("option", ["validity_type", "validity_end"])
def test_unknown_values_are_rejected(spark, option):
    with pytest.raises(ConfigurationError, match=f"{option} must be one of"):
        SCD2Loader(spark).transform(
            snapshot(spark, "2024-01-01", (1, "A")), "id", **{option: False}
        )


@pytest.mark.parametrize(
    ("options", "ends"),
    [
        ({}, ("2024-01-02", "2024-01-05")),
        (INCLUSIVE, ("2024-01-01 23:59:59", "2024-01-04 23:59:59")),
        (DATE, ("2024-01-02", "2024-01-05")),
        (DATE_INCLUSIVE, ("2024-01-01", "2024-01-04")),
    ],
)
def test_change_feed(spark, table, options, ends):
    def load(*rows):
        return (
            CDCLoader(spark)
            .load_scd2(changes(spark, *rows), table, "id", "at", **options)
            .table
        )

    load(("c", 1, "A", "2024-01-01"), ("u", 1, "B", "2024-01-02"))
    batch = [("d", 1, None, "2024-01-05")]
    expected = [
        (1, "A", "2024-01-01", ends[0]),
        (1, "B", "2024-01-02", ends[1]),
    ]
    assert history(load(*batch)) == expected
    # A repeated delete and a change from before it are both skipped.
    assert history(load(*batch, ("u", 1, "late", "2024-01-04"))) == expected
    assert history(load(("c", 1, "D", "2024-01-05"))) == [
        *expected,
        (1, "D", "2024-01-05", OPEN),
    ]


def test_change_feed_with_times_stored_as_dates(spark, table):
    """The recipe in the docs: a date first in sequence_columns, then the time."""
    feed = changes(
        spark,
        ("c", 1, "A", "2024-01-01 08:00:00"),
        ("u", 1, "B", "2024-01-01 17:00:00"),
        ("u", 1, "C", "2024-01-02 09:00:00"),
    ).selectExpr("*", "to_date(at) AS day")
    result = (
        CDCLoader(spark)
        .load_scd2(feed, table, "id", ["day", "at"], **DATE_INCLUSIVE)
        .table
    )
    assert history(result) == [
        (1, "B", "2024-01-01", "2024-01-01"),
        (1, "C", "2024-01-02", OPEN),
    ]
