"""load(full_history=True): build a table's whole history from one source."""

from __future__ import annotations

from datetime import date

import pyspark.sql.functions as f
import pytest
from pyspark.sql.utils import AnalysisException

import loadx
from loadx import SCD2ColumnNames, SCD2Loader, SourceType
from loadx.exceptions import (
    ConfigurationError,
    DataValidationError,
    EmptyDataExceptionError,
    OldDataExceptionError,
)
from loadx.scd2.delta import read_last_snapshot, record_last_snapshot

# Key 1 changes on day 2. Key 2 is missing on day 3 and back on day 4.
ROWS = [
    (1, "A", 1),
    (2, "B", 1),
    (1, "C", 2),
    (2, "B", 2),
    (1, "C", 3),
    (1, "C", 4),
    (2, "B", 4),
]
DAYS = (1, 2, 3, 4)


def archive(spark, rows=ROWS, days=DAYS, schema="id int, city string"):
    return spark.createDataFrame(
        [(*values, date(2024, 1, day)) for *values, day in rows if day in days],
        f"{schema}, snapshot_date date",
    )


def stored(spark, table):
    """All columns except the time of the load."""
    df = spark.table(table).drop("insert_date")
    return sorted(map(tuple, df.collect()), key=repr)


def versions(spark, table):
    """Rows as (id, city, first day, last day); 31 stands for an active row."""
    df = spark.table(table).selectExpr(
        "id", "city", "day(valid_from) AS start", "day(valid_until) AS end"
    )
    return sorted(map(tuple, df.collect()))


def delta_version(spark, table):
    return spark.sql(f"DESCRIBE HISTORY {table} LIMIT 1").first()["version"]


def load_daily(spark, table, days=DAYS, **options):
    for day in days:
        SCD2Loader(spark).load(archive(spark, days=[day]), table, "id", **options)


def rebuild(spark, df, table, **options):
    return SCD2Loader(spark).load(df, table, "id", full_history=True, **options)


OPTIONS = [
    {},
    {"validity_type": "date"},
    {"validity_type": "date", "validity_end": "inclusive"},
    {"validity_end": "inclusive"},
    {"open_end_date": None},
    {"enable_latest_record_flag": True},
    {"source_type": SourceType.INCREMENTAL},
    {"scd_columns": SCD2ColumnNames(valid_from="start_at", valid_until="end_at")},
]


@pytest.mark.parametrize("options", OPTIONS, ids=str)
def test_first_load_and_rebuild_equal_daily_loads(spark, table, options):
    load_daily(spark, table, **options)
    expected = stored(spark, table)
    other = f"{table}_new"
    try:
        rebuild(spark, archive(spark), other, **options)
        assert stored(spark, other) == expected
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {other}")
    # Twice, because a repeated job must not change anything.
    for _ in range(2):
        summary = rebuild(spark, archive(spark), table, **options)
        assert stored(spark, table) == expected
        assert summary.rows_inserted == len(expected)


@pytest.mark.parametrize("options", OPTIONS, ids=str)
def test_daily_loads_continue_after_a_rebuild(spark, table, options):
    load_daily(spark, table, days=[3], **options)
    rebuild(spark, archive(spark, days=[1, 2, 3]), table, **options)
    before = stored(spark, table)
    repeated = SCD2Loader(spark).load(archive(spark, days=[3]), table, "id", **options)
    assert repeated.rows_inserted == repeated.rows_updated == 0
    assert stored(spark, table) == before

    load_daily(spark, table, days=[4], **options)
    continued = stored(spark, table)
    rebuild(spark, archive(spark), table, **options)
    assert stored(spark, table) == continued


def test_adds_older_history(spark, table):
    load_daily(spark, table, days=[3, 4])
    rebuild(spark, archive(spark), table)
    assert versions(spark, table) == [
        (1, "A", 1, 2),
        (1, "C", 2, 31),
        (2, "B", 1, 3),
        (2, "B", 4, 31),
    ]


def test_adds_a_late_snapshot(spark, table):
    load_daily(spark, table, days=[1, 3])
    with pytest.raises(OldDataExceptionError):
        load_daily(spark, table, days=[2])
    rebuild(spark, archive(spark, days=[1, 2, 3]), table)
    assert versions(spark, table) == [(1, "A", 1, 2), (1, "C", 2, 31), (2, "B", 1, 3)]


def test_applies_corrections_to_past_rows(spark, table):
    load_daily(spark, table)
    corrected = [(i, "X" if c == "A" else c, day) for i, c, day in ROWS]
    rebuild(spark, archive(spark, corrected), table)
    assert versions(spark, table) == [
        (1, "C", 2, 31),
        (1, "X", 1, 2),
        (2, "B", 1, 3),
        (2, "B", 4, 31),
    ]


def test_repairs_a_damaged_table(spark, table):
    load_daily(spark, table)
    expected = stored(spark, table)
    spark.sql(f"INSERT INTO {table} SELECT * FROM {table} WHERE active_flag")
    with pytest.raises(DataValidationError):
        load_daily(spark, table, days=[4])
    rebuild(spark, archive(spark), table)
    assert stored(spark, table) == expected


@pytest.mark.parametrize("days", [[4], [2, 3, 4]])
def test_rejects_a_source_that_starts_too_late(spark, table, days):
    load_daily(spark, table)
    version = delta_version(spark, table)
    df = archive(spark, days=days)
    for run in (SCD2Loader(spark).load, SCD2Loader(spark).preview):
        with pytest.raises(DataValidationError, match="older versions would be lost"):
            run(df, table, "id", full_history=True)
    assert delta_version(spark, table) == version


@pytest.mark.parametrize("recorded", [True, False])
def test_rejects_a_source_that_ends_too_early(spark, table, recorded):
    # The last load only closes key 2, so no version starts on its date.
    load_daily(spark, table, days=[1, 2, 3])
    if not recorded:
        spark.sql(
            f"ALTER TABLE {table} UNSET TBLPROPERTIES ('loadx.last_snapshot_micros')"
        )
    version = delta_version(spark, table)
    with pytest.raises(OldDataExceptionError):
        rebuild(spark, archive(spark, days=[1, 2]), table)
    assert delta_version(spark, table) == version


@pytest.mark.parametrize(
    "options",
    [
        {"validity_end": "inclusive"},
        {"validity_type": "date", "validity_end": "inclusive", "open_end_date": None},
    ],
    ids=str,
)
def test_an_inclusive_end_counts_as_the_next_day(spark, table, options):
    load_daily(spark, table, days=[1, 2, 3], **options)
    spark.sql(f"ALTER TABLE {table} UNSET TBLPROPERTIES ('loadx.last_snapshot_micros')")
    with pytest.raises(OldDataExceptionError):
        rebuild(spark, archive(spark, days=[1, 2]), table, **options)
    rebuild(spark, archive(spark, days=[1, 2, 3]), table, **options)


def test_a_deletion_counts_even_if_an_older_date_is_recorded(spark, table):
    load_daily(spark, table, days=[1, 2])
    recorded = read_last_snapshot(spark, table)
    load_daily(spark, table, days=[3])
    record_last_snapshot(spark, table, recorded)
    with pytest.raises(OldDataExceptionError):
        rebuild(spark, archive(spark, days=[1, 2]), table)


@pytest.mark.parametrize(
    "options",
    [{"validity_end": "inclusive"}, {"open_end_date": None}, {"validity_type": "date"}],
    ids=str,
)
def test_rejects_other_options_than_the_table_has(spark, table, options):
    load_daily(spark, table)
    before = stored(spark, table)
    with pytest.raises(DataValidationError):
        rebuild(spark, archive(spark), table, **options)
    assert stored(spark, table) == before


def test_skipped_snapshots_do_not_look_like_deletions(spark, table):
    """Days before the last loaded one are ignored, also as the next day of a version."""
    rows = [(1, "A", day) for day in range(1, 6)]
    for day in (1, 3):
        SCD2Loader(spark).load(archive(spark, rows, [day]), table, "id")
    SCD2Loader(spark).load(archive(spark, rows, range(1, 6)), table, "id")
    assert versions(spark, table) == [(1, "A", 1, 31)]


def test_keys_without_any_snapshot(spark, table):
    load_daily(spark, table)
    only_first = archive(spark, [row for row in ROWS if row[0] == 1])
    with pytest.raises(DataValidationError, match="1 of the 2 keys"):
        rebuild(spark, only_first, table, max_delete_fraction=0)
    other_type = only_first.withColumn("id", f.col("id").cast("bigint"))
    with pytest.raises(DataValidationError, match="1 of the 2 keys"):
        rebuild(spark, other_type, table, max_delete_fraction=0)
    rebuild(spark, other_type, table, max_delete_fraction=0.5)
    rebuild(spark, only_first, table)
    assert versions(spark, table) == [(1, "A", 1, 2), (1, "C", 2, 31)]


@pytest.mark.parametrize("value", ["false", "true", None, 1])
def test_full_history_must_be_a_boolean(spark, table, value):
    with pytest.raises(ConfigurationError, match="full_history must be"):
        SCD2Loader(spark).load(archive(spark), table, "id", full_history=value)


def test_rejects_a_table_without_start_dates(spark, table):
    load_daily(spark, table)
    spark.sql(f"UPDATE {table} SET valid_from = NULL")
    with pytest.raises(DataValidationError, match="no value in valid_from"):
        rebuild(spark, archive(spark), table)


def test_rejects_a_source_from_a_session_with_another_schema(spark, table):
    load_daily(spark, table)
    before = stored(spark, table)
    schema = f"{table}_schema"
    spark.sql(f"CREATE SCHEMA {schema}")
    other = spark.newSession()
    try:
        other.sql(f"USE {schema}")
        with pytest.raises(ConfigurationError, match="another Spark session"):
            rebuild(spark, archive(other), table)
    finally:
        spark.sql(f"DROP SCHEMA {schema} CASCADE")
    assert stored(spark, table) == before


@pytest.mark.parametrize(
    ("rows", "options", "error"),
    [
        ([], {}, EmptyDataExceptionError),
        ([*ROWS, (1, "other", 2)], {}, DataValidationError),
        ([*ROWS, (None, "D", 2)], {}, DataValidationError),
        (ROWS, {"max_delete_fraction": 0.1}, DataValidationError),
    ],
    ids=["empty", "conflict", "null key", "incomplete snapshot"],
)
def test_a_rejected_rebuild_keeps_the_table(spark, table, rows, options, error):
    load_daily(spark, table)
    version = delta_version(spark, table)
    with pytest.raises(error):
        rebuild(spark, archive(spark, rows), table, **options)
    assert delta_version(spark, table) == version


def test_new_and_missing_columns(spark, table):
    load_daily(spark, table, days=[1, 2])
    with_email = archive(
        spark,
        [(i, c, None if day < 3 else "e", day) for i, c, day in ROWS],
        schema="id int, city string, email string",
    )
    with pytest.raises(DataValidationError, match="email"):
        rebuild(spark, with_email, table)
    rebuild(spark, with_email, table, add_new_columns=True)
    emails = spark.table(table).filter("id = 1").orderBy("valid_from")
    assert [r["email"] for r in emails.collect()] == [None, None, "e"]
    with pytest.raises(DataValidationError, match="email"):
        rebuild(spark, archive(spark), table)


def test_keeps_types_partitions_and_properties(spark, table):
    unpartitioned = f"{table}_source"
    load_daily(spark, unpartitioned, days=[1])
    spark.sql(
        f"CREATE TABLE {table} USING delta PARTITIONED BY (active_flag) "
        f"TBLPROPERTIES ('team' = 'me') AS SELECT * FROM {unpartitioned}"
    )
    spark.sql(f"DROP TABLE {unpartitioned}")
    # An archive read from files often has text or wider numbers.
    df = archive(spark).selectExpr("CAST(id AS string) AS id", "city", "snapshot_date")
    schema = [(c.name, c.dataType) for c in spark.table(table).schema]
    rebuild(spark, df, table)
    assert [(c.name, c.dataType) for c in spark.table(table).schema] == schema
    detail = spark.sql(f"DESCRIBE DETAIL {table}").first()
    assert detail["partitionColumns"] == ["active_flag"]
    assert detail["properties"]["team"] == "me"
    summary = SCD2Loader(spark).load(archive(spark, days=[4]), table, "id")
    assert summary.rows_inserted == summary.rows_updated == 0


def test_records_the_last_snapshot(spark, table):
    load_daily(spark, table, days=[1])
    first = read_last_snapshot(spark, table)
    # Day 3 repeats day 2, so no row holds its date.
    same = [(1, "A", 1), (1, "A", 3)]
    rebuild(spark, archive(spark, same), table)
    assert read_last_snapshot(spark, table) == first + 2 * 24 * 3600 * 1_000_000


def test_fills_an_emptied_table(spark, table):
    load_daily(spark, table, days=[1])
    spark.sql(f"DELETE FROM {table}")
    spark.sql(f"ALTER TABLE {table} UNSET TBLPROPERTIES ('loadx.last_snapshot_micros')")
    rebuild(spark, archive(spark, days=[2, 3]), table)
    assert versions(spark, table) == [(1, "C", 2, 31), (2, "B", 2, 3)]


def test_preview_shows_the_replacement(spark, table):
    load_daily(spark, table, days=[3, 4])
    before = stored(spark, table)
    version = delta_version(spark, table)
    changes = SCD2Loader(spark).preview(archive(spark), table, "id", full_history=True)
    shown = {
        kind: sorted(
            map(
                tuple,
                changes.filter(f"_change_type = '{kind}'")
                .drop("_change_type", "insert_date")
                .collect(),
            ),
            key=repr,
        )
        for kind in ("delete", "insert")
    }
    assert delta_version(spark, table) == version
    rebuild(spark, archive(spark), table)
    assert shown == {"delete": before, "insert": stored(spark, table)}


def test_declared_table(spark, table):
    def declare(full_history):
        @loadx.table(
            name=table,
            primary_key="id",
            write_strategy="scd2",
            full_history=full_history,
        )
        def dim(first_day):
            values = ", ".join(f"({i}, '{c}', DATE '2024-01-0{d}')" for i, c, d in ROWS)
            return spark.sql(
                f"SELECT * FROM VALUES {values} AS t(id, city, snapshot_date) "  # noqa: S608 -- test data
                f"WHERE day(snapshot_date) >= {first_day}"
            )

        return dim

    declare(full_history=False).load(4)
    declare(full_history=True).load(1)
    assert len(versions(spark, table)) == 4
    with pytest.raises(ConfigurationError, match="full_history"):
        declare(full_history=True).generate_sql(1)
    assert declare(full_history=False).generate_sql(4)


def test_a_table_that_is_not_scd2_is_rejected(spark, table):
    archive(spark).write.format("delta").saveAsTable(table)
    with pytest.raises((DataValidationError, AnalysisException)):
        rebuild(spark, archive(spark), table)
    assert spark.table(table).count() == len(ROWS)
