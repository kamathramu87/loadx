"""validity_type and validity_overlap against real local Delta tables."""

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
NO_OVERLAP = {"validity_overlap": False}
DATE_NO_OVERLAP = {**DATE, **NO_OVERLAP}
OPEN = "9999-12-31"
MODES = {
    "timestamps": {},
    "timestamps_without_overlap": NO_OVERLAP,
    "dates": DATE,
    "dates_without_overlap": DATE_NO_OVERLAP,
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
        (NO_OVERLAP, "2024-02-29 23:59:59", "timestamp"),
        (DATE, "2024-03-01", "date"),
        ({"validity_type": ValidityType.DATE, **NO_OVERLAP}, "2024-02-29", "date"),
    ],
)
def test_end_of_a_changed_and_a_deleted_version(
    spark, table, options, end, column_type
):
    loader = SCD2Loader(spark)
    first = snapshot(spark, "2024-02-01", (1, "A"), (2, "B"))
    loader.load(first, table, "id", **options)
    second = snapshot(spark, "2024-03-01", (1, "C"))
    result = loader.load(second, table, "id", **options)
    expected = [
        (1, "A", "2024-02-01", end),
        (1, "C", "2024-03-01", OPEN),
        (2, "B", "2024-02-01", end),
    ]
    assert history(result) == expected
    types = dict(result.dtypes)
    assert (types["valid_from"], types["valid_until"]) == (column_type, column_type)
    # Repeating the load changes nothing, and one call gives the same history.
    assert history(loader.load(second, table, "id", **options)) == expected
    at_once = loader.transform(first.union(second), "id", **options)
    assert history(at_once) == expected


def test_times_of_day_without_overlap(spark, table):
    loader = SCD2Loader(spark)
    for time, city in (("10:00:00", "A"), ("10:00:01", "B"), ("14:30:15", "C")):
        df = snapshot(spark, f"2024-01-01 {time}", (1, city))
        loader.load(df, table, "id", **NO_OVERLAP)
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
    ).filter("id = 2")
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
    options = {**DATE_NO_OVERLAP, "open_end_date": end}
    loader = SCD2Loader(spark)
    loader.load(
        snapshot(spark, "2024-01-01", (1, "A"), (2, "B")), table, "id", **options
    )
    result = loader.load(
        snapshot(spark, "2024-01-02", (1, "C"), (2, "B")), table, "id", **options
    )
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
        (DATE_NO_OVERLAP, "2024-01-01 10:00:00", "has a time of day"),
        (NO_OVERLAP, "2024-01-01 10:00:00.5", "has fractions of a second"),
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
    ("first", "second", "error"),
    [
        ({}, NO_OVERLAP, ConfigurationError),
        (NO_OVERLAP, {}, ConfigurationError),
        ({}, DATE, DataValidationError),
        (DATE_NO_OVERLAP, NO_OVERLAP, DataValidationError),
    ],
)
def test_changing_the_setting_of_a_table_is_rejected(
    spark, table, first, second, error
):
    loader = SCD2Loader(spark)
    loader.load(snapshot(spark, "2024-01-01", (1, "A")), table, "id", **first)
    before = history(spark.table(table))
    with pytest.raises(error, match="validity_"):
        loader.load(snapshot(spark, "2024-01-02", (1, "B")), table, "id", **second)
    with pytest.raises(error, match="validity_"):
        CDCLoader(spark).load_scd2(
            changes(spark, ("u", 1, "B", "2024-01-02")).withColumnRenamed(
                "at", "snapshot_date"
            ),
            table,
            "id",
            "snapshot_date",
            **second,
        )
    assert history(spark.table(table)) == before


def test_unknown_validity_type_is_rejected(spark):
    with pytest.raises(ConfigurationError, match="validity_type must be one of"):
        SCD2Loader(spark).transform(
            snapshot(spark, "2024-01-01", (1, "A")), "id", validity_type="day"
        )


@pytest.mark.parametrize(
    ("options", "ends"),
    [
        ({}, ("2024-01-02", "2024-01-05")),
        (NO_OVERLAP, ("2024-01-01 23:59:59", "2024-01-04 23:59:59")),
        (DATE, ("2024-01-02", "2024-01-05")),
        (DATE_NO_OVERLAP, ("2024-01-01", "2024-01-04")),
    ],
)
def test_change_feed(spark, table, options, ends):
    def load(*rows):
        return CDCLoader(spark).load_scd2(
            changes(spark, *rows), table, "id", "at", **options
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
    result = CDCLoader(spark).load_scd2(
        feed, table, "id", ["day", "at"], **DATE_NO_OVERLAP
    )
    assert history(result) == [
        (1, "B", "2024-01-01", "2024-01-01"),
        (1, "C", "2024-01-02", OPEN),
    ]
