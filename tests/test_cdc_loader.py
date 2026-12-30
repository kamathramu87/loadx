"""CDCLoader against real local Delta tables."""

from __future__ import annotations

import random

import pyspark.sql.functions as f
import pytest

from loadx import CDCLoader, CDCOperations, SCD2Loader
from loadx.exceptions import (
    BusinessKeysEmptyError,
    ConfigurationError,
    DataValidationError,
)

SCHEMA = "op string, id int, city string, changed_at string, pos long"
SEQUENCE = ["changed_at", "pos"]
OPEN = "9999-12-31"


@pytest.fixture
def loader(spark):
    return CDCLoader(spark)


def changes(spark, *rows):
    """Records from (op, id, city, day, position)."""
    return spark.createDataFrame(
        [
            (op, key, city, f"2024-01-{day:02d}", pos)
            for op, key, city, day, pos in rows
        ],
        SCHEMA,
    )


def current(df):
    return sorted((r["id"], r["city"]) for r in df.collect())


def history(df):
    """Rows as (id, city, first day, last day or None, deleted)."""
    rows = df.select(
        "id",
        "city",
        f.date_format("valid_from", "yyyy-MM-dd"),
        f.date_format("valid_until", "yyyy-MM-dd"),
        "delete_flag",
    ).collect()
    return sorted(
        (key, city, int(start[-2:]), None if end == OPEN else int(end[-2:]), deleted)
        for key, city, start, end, deleted in rows
    )


# ---------------------------------------------------------------------------
# Without history
# ---------------------------------------------------------------------------


def test_scd1_applies_inserts_updates_and_deletes(spark, loader, table):
    first = changes(
        spark, ("I", 1, "A", 1, 1), ("I", 2, "B", 1, 2), ("I", 3, "C", 1, 3)
    )
    result = loader.load_scd1(first, table, "id", SEQUENCE).table
    assert current(result) == [(1, "A"), (2, "B"), (3, "C")]
    assert "op" not in result.columns

    second = changes(
        spark, ("U", 1, "X", 2, 4), ("D", 2, None, 2, 5), ("I", 4, "D", 2, 6)
    )
    result = loader.load_scd1(second, table, "id", SEQUENCE).table
    assert current(result) == [(1, "X"), (3, "C"), (4, "D")]


def test_scd1_last_change_in_a_batch_wins_whatever_the_row_order(spark, loader, table):
    batch = changes(
        spark,
        ("U", 1, "last", 1, 3),
        ("I", 1, "first", 1, 1),
        ("D", 1, None, 1, 2),
        ("D", 2, None, 2, 2),
        ("I", 2, "gone", 1, 9),
    )
    assert current(loader.load_scd1(batch, table, "id", SEQUENCE).table) == [
        (1, "last")
    ]


def test_scd1_skips_older_changes_and_repeated_batches(spark, loader, table):
    batch = changes(spark, ("I", 1, "new", 5, 5), ("I", 2, "x", 5, 6))
    loader.load_scd1(batch, table, "id", SEQUENCE)
    late = changes(spark, ("U", 1, "old", 4, 9), ("D", 2, None, 5, 5))
    loader.load_scd1(late, table, "id", SEQUENCE)
    result = loader.load_scd1(batch, table, "id", SEQUENCE).table
    assert current(result) == [(1, "new"), (2, "x")]


def test_scd1_unchanged_values_still_advance_the_sequence(spark, loader, table):
    loader.load_scd1(changes(spark, ("I", 1, "A", 1, 1)), table, "id", SEQUENCE)
    loader.load_scd1(changes(spark, ("U", 1, "A", 5, 5)), table, "id", SEQUENCE)
    late = changes(spark, ("U", 1, "late", 3, 3))
    assert current(loader.load_scd1(late, table, "id", SEQUENCE).table) == [(1, "A")]


@pytest.mark.parametrize("change", [("U", 1, "B", 1, 1), ("D", 1, None, 1, 1)])
def test_scd1_rejects_a_different_change_with_the_stored_sequence(
    spark, loader, table, change
):
    loader.load_scd1(changes(spark, ("I", 1, "A", 1, 1)), table, "id", SEQUENCE)
    with pytest.raises(DataValidationError, match="same sequence"):
        loader.load_scd1(changes(spark, change), table, "id", SEQUENCE)
    assert current(spark.table(table)) == [(1, "A")]


def test_scd1_continues_a_table_without_sequence_values(spark, loader, table):
    existing = spark.createDataFrame(
        [(1, "A", None, None)], "id int, city string, changed_at string, pos long"
    )
    existing.write.format("delta").saveAsTable(table)
    batch = changes(spark, ("U", 1, "B", 1, 1))
    assert current(loader.load_scd1(batch, table, "id", SEQUENCE).table) == [(1, "B")]


def test_scd1_rejects_different_columns(spark, loader, table):
    batch = changes(spark, ("I", 1, "A", 1, 1))
    loader.load_scd1(batch, table, "id", SEQUENCE)
    with pytest.raises(DataValidationError, match="columns differ"):
        loader.load_scd1(batch.withColumn("x", f.lit(1)), table, "id", SEQUENCE)


# ---------------------------------------------------------------------------
# With history
# ---------------------------------------------------------------------------


def test_scd2_keeps_every_version_and_closes_deleted_keys(spark, loader, table):
    loader.load_scd2(
        changes(spark, ("I", 1, "A", 1, 1), ("I", 2, "B", 1, 2), ("U", 1, "C", 2, 3)),
        table,
        "id",
        SEQUENCE,
    )
    result = loader.load_scd2(
        changes(spark, ("U", 1, "D", 3, 4), ("D", 2, None, 4, 5), ("I", 2, "E", 6, 6)),
        table,
        "id",
        SEQUENCE,
    ).table
    assert history(result) == [
        (1, "A", 1, 2, False),
        (1, "C", 2, 3, False),
        (1, "D", 3, None, False),
        (2, "B", 1, 4, True),
        (2, "E", 6, None, False),
    ]
    assert not {"op", "pos", "upsert_flag"} & set(result.columns)


def test_scd2_keys_may_arrive_out_of_order_with_each_other(spark, loader, table):
    """A later change of one key does not block an earlier change of another."""
    loader.load_scd2(
        changes(spark, ("I", 1, "A", 1, 1), ("I", 2, "B", 9, 2)), table, "id", SEQUENCE
    )
    result = loader.load_scd2(
        changes(spark, ("U", 1, "C", 5, 3), ("I", 3, "D", 4, 4)), table, "id", SEQUENCE
    ).table
    assert history(result) == [
        (1, "A", 1, 5, False),
        (1, "C", 5, None, False),
        (2, "B", 9, None, False),
        (3, "D", 4, None, False),
    ]


def test_scd2_skips_older_changes_of_a_key(spark, loader, table):
    loader.load_scd2(
        changes(spark, ("I", 1, "A", 5, 1), ("I", 2, "B", 1, 2), ("D", 2, None, 5, 3)),
        table,
        "id",
        SEQUENCE,
    )
    late = changes(spark, ("U", 1, "late", 3, 4), ("U", 2, "late", 4, 5))
    result = loader.load_scd2(late, table, "id", SEQUENCE).table
    assert history(result) == [(1, "A", 5, None, False), (2, "B", 1, 5, True)]


def test_scd2_only_the_last_change_at_one_time_becomes_a_version(spark, loader, table):
    batch = changes(
        spark,
        ("U", 1, "B", 1, 2),
        ("I", 1, "A", 1, 1),
        ("I", 2, "X", 1, 3),
        ("D", 2, None, 1, 4),
    )
    result = loader.load_scd2(batch, table, "id", SEQUENCE).table
    assert history(result) == [(1, "B", 1, None, False)]


@pytest.mark.parametrize("change", [("U", 1, "B", 1, 2), ("D", 1, None, 1, 2)])
def test_scd2_rejects_a_different_change_with_the_stored_time(
    spark, loader, table, change
):
    loader.load_scd2(changes(spark, ("I", 1, "A", 1, 1)), table, "id", SEQUENCE)
    with pytest.raises(DataValidationError, match="same changed_at"):
        loader.load_scd2(changes(spark, change), table, "id", SEQUENCE)
    assert history(spark.table(table)) == [(1, "A", 1, None, False)]


def test_scd2_key_recreated_at_the_time_of_its_delete(spark, loader, table):
    loader.load_scd2(
        changes(spark, ("I", 1, "A", 1, 1), ("D", 1, None, 5, 2)), table, "id", SEQUENCE
    )
    result = loader.load_scd2(
        changes(spark, ("I", 1, "B", 5, 3)), table, "id", SEQUENCE
    ).table
    assert history(result) == [(1, "A", 1, 5, True), (1, "B", 5, None, False)]


def test_scd2_continues_from_a_snapshot(spark, loader, table):
    """Changes the snapshot already contains are skipped, even for unchanged keys."""
    scd2 = SCD2Loader(spark)
    for day in (1, 5):
        snapshot = spark.createDataFrame(
            [(1, "A", f"2024-01-0{day}"), (2, "B", f"2024-01-0{day}")],
            "id int, city string, changed_at string",
        )
        scd2.load(snapshot, table, "id", date_column="changed_at")
    result = loader.load_scd2(
        changes(spark, ("U", 1, "stale", 3, 1), ("U", 2, "C", 6, 2)),
        table,
        "id",
        SEQUENCE,
    ).table
    assert history(result) == [
        (1, "A", 1, None, False),
        (2, "B", 1, 6, False),
        (2, "C", 6, None, False),
    ]


def test_scd2_options(spark, loader, table):
    options = {
        "ignore_columns": ["note"],
        "non_copy_fields": ["source_file"],
        "open_end_date": None,
        "scd_columns": {"valid_from": "start", "valid_until": "end"},
        "enable_latest_record_flag": True,
    }

    def load(*rows):
        batch = (
            changes(spark, *rows)
            .withColumn("note", f.col("pos").cast("string"))
            .withColumn("source_file", f.lit("x"))
        )
        return loader.load_scd2(batch, table, "id", SEQUENCE, **options).table

    load(("I", 1, "A", 1, 1), ("I", 2, "B", 1, 2))
    load(("U", 1, "A", 2, 3), ("D", 2, None, 2, 4))
    result = load(("I", 2, "C", 3, 5))
    assert "source_file" not in result.columns
    rows = result.select(
        "id", "city", "note", f.col("end").isNull(), "latest_record_flag"
    ).collect()
    assert sorted(map(tuple, rows)) == [
        (1, "A", "1", True, True),
        (2, "B", "2", False, False),
        (2, "C", "5", True, True),
    ]


# ---------------------------------------------------------------------------
# Both
# ---------------------------------------------------------------------------


@pytest.fixture(params=["load_scd1", "load_scd2"])
def load(request, loader):
    return getattr(loader, request.param)


def test_empty_batches_are_allowed(spark, load, table):
    empty = changes(spark)
    assert load(empty, table, "id", SEQUENCE).table.isEmpty()
    load(changes(spark, ("I", 1, "A", 1, 1)), table, "id", SEQUENCE)
    assert load(empty, table, "id", SEQUENCE).table.count() == 1


def test_deletes_of_unknown_keys_do_nothing(spark, load, table):
    batch = changes(spark, ("D", 1, "A", 1, 1))
    assert load(batch, table, "id", SEQUENCE).table.isEmpty()
    assert load(batch, table, "id", SEQUENCE).table.isEmpty()


def test_custom_operation_values_and_special_column_names(spark, load, table):
    batch = spark.createDataFrame(
        [
            (2, 1, "A", "2024-01-01", 1),
            (3, 1, "A", "2024-01-02", 2),
            (4, 1, "B", "2024-01-02", 2),
            (2, 2, "C", "2024-01-01", 3),
            (1, 2, "C", "2024-01-03", 4),
        ],
        "`__$operation` int, `item.id` int, `the-city` string, `at.time` string, "
        "`lsn-1` int",
    )
    result = load(
        batch,
        table,
        "item.id",
        ["at.time", "lsn-1"],
        operation_column="__$operation",
        operations=CDCOperations(upsert=("2", "4"), delete=("1",), ignore=("3",)),
    ).table
    if "valid_until" in result.columns:
        result = result.filter("active_flag")
    assert [r["the-city"] for r in result.collect()] == ["B"]


def test_delta_change_data_feed_in_a_stream(spark, load, table, tmp_path):
    """The default operations read Delta's own feed, one micro-batch at a time."""
    source = f"{table}_source"
    spark.sql(
        f"CREATE TABLE {source} (id int, city string) USING delta "
        "TBLPROPERTIES (delta.enableChangeDataFeed = true)"
    )
    try:
        spark.sql(f"INSERT INTO {source} VALUES (1, 'A'), (2, 'B')")
        spark.sql(f"UPDATE {source} SET city = 'C' WHERE id = 1")
        spark.sql(f"DELETE FROM {source} WHERE id = 2")

        def apply(batch, _):
            getattr(CDCLoader(batch.sparkSession), load.__name__)(
                batch,
                table,
                "id",
                ["_commit_timestamp", "_commit_version"],
                operation_column="_change_type",
            )

        feed = (
            spark.readStream.format("delta")
            .option("readChangeFeed", "true")
            .option("startingVersion", 0)
            .table(source)
        )
        query = (
            feed.writeStream.foreachBatch(apply)
            .option("checkpointLocation", str(tmp_path))
            .trigger(availableNow=True)
            .start()
        )
        query.awaitTermination()
        result = spark.table(table)
        if "active_flag" in result.columns:
            assert result.count() == 3
            result = result.filter("active_flag")
        assert current(result) == [(1, "C")]
    finally:
        spark.sql(f"DROP TABLE {source}")


@pytest.mark.parametrize(
    ("rows", "message"),
    [
        ([("T", 1, "A", 1, 1)], r"Unknown values in operation column 'op': \['T'\]"),
        ([(None, 1, "A", 1, 1)], r"Unknown values.*None"),
        ([("I", None, "A", 1, 1)], "null value"),
        ([("I", 1, "A", 1, None)], "null value"),
        ([("I", 1, "A", 1, 1), ("U", 1, "B", 1, 1)], "same business key and sequence"),
        ([("I", 1, "A", 1, 1), ("D", 1, "A", 1, 1)], "same business key and sequence"),
    ],
)
def test_invalid_records_are_rejected(spark, load, table, rows, message):
    with pytest.raises(DataValidationError, match=message):
        load(changes(spark, *rows), table, "id", SEQUENCE)
    assert not spark.catalog.tableExists(table)


@pytest.mark.parametrize(
    ("overrides", "error", "message"),
    [
        ({"business_keys": []}, BusinessKeysEmptyError, "business_keys"),
        ({"sequence_columns": []}, ConfigurationError, "sequence_columns"),
        ({"sequence_columns": ["id"]}, ConfigurationError, "different columns"),
        ({"sequence_columns": "nope"}, DataValidationError, "Missing required"),
        ({"non_copy_fields": ["pos"]}, ConfigurationError, "non_copy_fields"),
        ({"non_copy_fields": ["nope"]}, DataValidationError, "non_copy_fields"),
    ],
)
def test_invalid_settings_are_rejected(spark, load, table, overrides, error, message):
    settings = {"business_keys": "id", "sequence_columns": SEQUENCE, **overrides}
    with pytest.raises(error, match=message):
        load(changes(spark, ("I", 1, "A", 1, 1)), table, **settings)


@pytest.mark.parametrize(
    ("settings", "message"),
    [({"upsert": ("i", "D")}, "more than one meaning"), ({"delete": "d"}, "tuple")],
)
def test_invalid_operations_are_rejected(settings, message):
    with pytest.raises(ConfigurationError, match=message):
        CDCOperations(**settings)


def test_random_feed_matches_a_simple_model_and_can_be_repeated(spark, loader, table):
    rng = random.Random(7)
    rows = [
        (
            rng.choice(["I", "U", "D"]),
            rng.randint(1, 8),
            rng.choice("AB"),
            rng.randint(1, 28),
            pos,
        )
        for pos in range(120)
    ]
    rows.sort(key=lambda r: (r[3], r[4]))

    # Last change per key and day, then a version whenever the value changes.
    daily = {(key, day): (op, city) for op, key, city, day, _ in rows}
    versions = []
    for key in range(1, 9):
        open_version = None
        for day in range(1, 29):
            op, city = daily.get((key, day), (None, None))
            if op is None or (open_version and op != "D" and open_version[0] == city):
                continue
            if open_version:
                versions.append((key, *open_version, day, op == "D"))
            open_version = None if op == "D" else (city, day)
        if open_version:
            versions.append((key, *open_version, None, False))

    batches = [
        [r for r in rows if low <= r[3] < high]
        for low, high in ((1, 9), (9, 20), (20, 29))
    ]
    for batch in batches:
        rng.shuffle(batch)
    scd1_table = f"{table}_scd1"
    try:
        for batch in batches:
            df = changes(spark, *batch)
            scd1 = loader.load_scd1(df, scd1_table, "id", SEQUENCE).table
            loader.load_scd2(df, table, "id", SEQUENCE)
        for batch in batches:
            scd2 = loader.load_scd2(changes(spark, *batch), table, "id", SEQUENCE).table
        assert history(scd2) == sorted(versions)
        expected = sorted((key, city) for key, city, _, end, _ in versions if not end)
        assert current(scd1) == expected
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {scd1_table}")
