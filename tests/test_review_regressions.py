from __future__ import annotations

from datetime import datetime

import pytest
import pyspark.sql.functions as f

from loadx import SCD2ColumnNames, SCD2Loader, SourceType
from loadx.exceptions import ConfigurationError, DataValidationError
from loadx.scd2.config import SCD2Config, internal_columns
from loadx.scd2.transforms import validate_config


@pytest.mark.parametrize(
    "name", sorted(internal_columns("snapshot_date") - {"delete_flag"})
)
def test_delete_flag_cannot_shadow_processing_columns(name):
    config = SCD2Config.create("id", scd_columns=SCD2ColumnNames(delete_flag=name))
    with pytest.raises(ConfigurationError, match="collide with internal"):
        validate_config(config)


@pytest.mark.parametrize("name", ["latest_record_flag", "delete_flag"])
def test_disabled_output_names_cannot_hide_duplicates(name):
    config = SCD2Config.create(
        "id",
        source_type=SourceType.INCREMENTAL,
        scd_columns=SCD2ColumnNames(row_hash=name),
    )
    with pytest.raises(ConfigurationError, match="Duplicate output"):
        validate_config(config)


@pytest.mark.parametrize(
    "before,after",
    [
        (("a|b", "c"), ("a", "b|c")),
        ((None, "x"), ("x", None)),
        ((None, ""), ("", "")),
    ],
)
def test_hash_preserves_boundaries_and_null_positions(spark, before, after):
    source = spark.createDataFrame(
        [(1, *before, datetime(2024, 1, 1)), (1, *after, datetime(2024, 1, 2))],
        "id long, a string, b string, snapshot_date timestamp",
    )
    result = SCD2Loader(spark).transform(source, "id")
    rows = result.orderBy("valid_from").collect()
    assert len(rows) == 2
    assert (rows[0].a, rows[0].b) == before
    assert (rows[1].a, rows[1].b) == after
    assert rows[0].row_hash != rows[1].row_hash
    assert rows[0].valid_until == rows[1].valid_from


def test_hash_is_stable_across_column_order_and_ignores_keys(spark):
    source = spark.createDataFrame(
        [(1, "A", "B", datetime(2024, 1, 1)), (2, "A", "B", datetime(2024, 1, 1))],
        "id long, a string, b string, snapshot_date timestamp",
    )
    loader = SCD2Loader(spark)
    first = loader.transform(source, "id")
    reordered = loader.transform(source.select(*reversed(source.columns)), "id")
    assert {r.row_hash for r in first.collect()} == {
        r.row_hash for r in reordered.collect()
    }
    assert first.select("row_hash").distinct().count() == 1


def test_existing_hashes_do_not_trigger_spurious_changes(spark):
    source = spark.createDataFrame(
        [(1, "A", datetime(2024, 1, 1))],
        "id long, city string, snapshot_date timestamp",
    )
    loader = SCD2Loader(spark)
    target = loader.transform(source, "id").withColumn("row_hash", f.lit("legacy-hash"))
    next_day = source.withColumn("snapshot_date", f.lit(datetime(2024, 1, 2)))
    result = loader.transform(next_day, "id", df_tgt=target)
    assert result.collect() == []


def test_hash_preserves_timestamp_microseconds(spark):
    source = spark.createDataFrame(
        [
            (1, datetime(2024, 1, 1, microsecond=1), datetime(2024, 1, 1)),
            (1, datetime(2024, 1, 1, microsecond=2), datetime(2024, 1, 2)),
        ],
        "id long, event_time timestamp, snapshot_date timestamp",
    )
    rows = SCD2Loader(spark).transform(source, "id").collect()
    assert len(rows) == 2
    assert rows[0].row_hash != rows[1].row_hash


def test_ignored_columns_and_key_only_sources(spark):
    source = spark.createDataFrame(
        [(1, "A", datetime(2024, 1, 1)), (1, "B", datetime(2024, 1, 2))],
        "id long, audit string, snapshot_date timestamp",
    )
    loader = SCD2Loader(spark)
    assert loader.transform(source, "id", ignore_columns=["audit"]).count() == 1
    assert loader.transform(source.drop("audit"), "id").count() == 1


@pytest.mark.parametrize(
    "key", ["n", "has_null", "count", "_validation_count", "_validation_count_"]
)
def test_validation_aliases_do_not_shadow_business_keys(spark, key):
    loader = SCD2Loader(spark)
    source = spark.createDataFrame(
        [(1, "A", datetime(2024, 1, 1))],
        f"{key} long, city string, snapshot_date timestamp",
    )
    target = loader.transform(source, key).localCheckpoint(eager=True)
    next_day = source.withColumn(
        "snapshot_date", f.lit(datetime(2024, 1, 2))
    ).withColumn("city", f.lit("B"))
    result = loader.transform(next_day, key, df_tgt=target)
    assert sorted(r.upsert_flag for r in result.collect()) == ["I", "U"]
    with pytest.raises(DataValidationError, match="more than one active"):
        loader.transform(next_day, key, df_tgt=target.unionByName(target))
    with pytest.raises(DataValidationError, match="null"):
        loader.transform(source.withColumn(key, f.lit(None).cast("long")), key)
    with pytest.raises(DataValidationError, match="conflicting rows"):
        loader.transform(source.unionByName(source.withColumn("city", f.lit("B"))), key)
    target.unpersist()


@pytest.mark.parametrize(
    "field",
    [
        "row_hash",
        "valid_from",
        "valid_until",
        "active_flag",
        "insert_date",
        "latest_record_flag",
    ],
)
def test_renamed_outputs_preserve_same_named_source_columns(spark, field):
    names = SCD2ColumnNames(**{field: f"scd_{field}"})
    loader = SCD2Loader(spark)
    source = spark.createDataFrame(
        [(1, "A", datetime(2024, 1, 1))],
        f"id long, {field} string, snapshot_date timestamp",
    )
    target = loader.transform(source, "id", scd_columns=names).localCheckpoint(
        eager=True
    )
    next_day = source.withColumn(
        "snapshot_date", f.lit(datetime(2024, 1, 2))
    ).withColumn(field, f.lit("B"))
    result = loader.transform(next_day, "id", df_tgt=target, scd_columns=names)
    assert sorted((r[field], r.upsert_flag) for r in result.collect()) == [
        ("A", "U"),
        ("B", "I"),
    ]
    target.unpersist()


@pytest.mark.parametrize("open_end", [None, datetime(9999, 12, 31)])
@pytest.mark.parametrize("custom_names", [False, True])
def test_reappearance_clears_previous_latest_flag(spark, open_end, custom_names):
    names = SCD2ColumnNames()
    if custom_names:
        names = SCD2ColumnNames(**{name: f"scd_{name}" for name in names.field_list()})
    loader = SCD2Loader(spark)

    def load(source, target=None):
        return loader.transform(
            source,
            ["id", "region"],
            df_tgt=target,
            open_end_date=open_end,
            scd_columns=names,
            enable_latest_record_flag=True,
        )

    def snapshot(rows):
        return spark.createDataFrame(
            rows, "id long, region string, city string, snapshot_date timestamp"
        )

    # Key 1 is deleted, while the same id in another region remains active.
    history = (
        load(
            snapshot(
                [
                    (1, "east", "A", datetime(2024, 1, 1)),
                    (1, "west", "B", datetime(2024, 1, 1)),
                    (1, "west", "B", datetime(2024, 1, 2)),
                ]
            )
        )
        .drop("upsert_flag")
        .localCheckpoint(eager=True)
    )
    original = history.filter("region = 'east'").first().asDict()
    new_source = snapshot(
        [(1, "east", "A", datetime(2024, 1, 3)), (1, "west", "B", datetime(2024, 1, 3))]
    )
    # The target contract does not require a snapshot_date column.
    changes = load(new_source, history.drop("snapshot_date")).localCheckpoint(
        eager=True
    )
    rows = changes.collect()
    assert len(rows) == 2
    update = next(row.asDict() for row in rows if row.upsert_flag == "U")
    assert update == {**original, names.latest_record_flag: False, "upsert_flag": "U"}
    match = ["id", "region", names.valid_from]
    merged = (
        history.join(changes.select(*match), match, "left_anti")
        .unionByName(changes.drop("upsert_flag"))
        .localCheckpoint(eager=True)
    )
    assert merged.filter(f.col(names.latest_record_flag)).count() == 2
    # A replay and a later unchanged snapshot must not emit a second flag update.
    assert load(new_source, merged).collect() == []
    assert (
        load(
            new_source.withColumn("snapshot_date", f.lit(datetime(2024, 1, 4))), merged
        ).collect()
        == []
    )
    for cached in (history, changes, merged):
        cached.unpersist()


def test_latest_flag_requires_target_metadata(spark):
    loader = SCD2Loader(spark)
    source = spark.createDataFrame(
        [(1, "A", datetime(2024, 1, 1))],
        "id long, city string, snapshot_date timestamp",
    )
    target = loader.transform(source, "id")
    with pytest.raises(DataValidationError, match="latest_record_flag"):
        loader.transform(source, "id", df_tgt=target, enable_latest_record_flag=True)


def test_transformation_keeps_insert_date_of_closed_versions(spark):
    loader = SCD2Loader(spark)
    schema = "id long, city string, snapshot_date string"
    written = datetime(2024, 1, 1, 8)
    target = loader.transform(
        spark.createDataFrame([(1, "A", "2024-01-01")], schema), "id"
    ).withColumn("insert_date", f.lit(written))
    source = spark.createDataFrame([(1, "B", "2024-01-02")], schema)

    result = loader.transform(source, "id", df_tgt=target)
    dates = {r.upsert_flag: r.insert_date for r in result.collect()}
    assert dates["U"] == written
    assert dates["I"] > written

    # insert_date is optional in the target, so there may be nothing to keep.
    result = loader.transform(source, "id", df_tgt=target.drop("insert_date"))
    assert result.filter("insert_date IS NULL").isEmpty()


def test_unknown_scd_columns_are_rejected():
    with pytest.raises(ConfigurationError, match="valid_form.*valid_from"):
        SCD2Config.create("id", scd_columns={"valid_form": "start"})


@pytest.mark.parametrize(
    "schema",
    [
        "id long, tags map<string,string>, snapshot_date string",
        "id long, tags struct<a:array<map<string,int>>>, snapshot_date string",
    ],
)
def test_map_columns_are_rejected_unless_left_out(spark, schema):
    loader = SCD2Loader(spark)
    source = spark.createDataFrame([(1, None, "2024-01-01")], schema)
    with pytest.raises(DataValidationError, match=r"Map columns.*\['tags'\]"):
        loader.transform(source, "id")
    result = loader.transform(source, "id", non_copy_fields=["tags"])
    assert result.count() == 1


@pytest.mark.parametrize("name", ["Valid_From", "DELETED", "Upsert_Flag"])
def test_reserved_names_ignore_case(spark, name):
    source = spark.createDataFrame(
        [(1, "A", "2024-01-01")], f"id long, {name} string, snapshot_date string"
    )
    with pytest.raises(DataValidationError, match=f"reserved.*{name}"):
        SCD2Loader(spark).transform(source, "id")


@pytest.mark.parametrize(
    ("columns", "message"),
    [
        ({"valid_from": "period", "valid_until": "Period"}, "Duplicate output"),
        ({"row_hash": "Deleted"}, "collide with internal"),
    ],
)
def test_output_name_checks_ignore_case(columns, message):
    config = SCD2Config.create("id", scd_columns=columns)
    with pytest.raises(ConfigurationError, match=message):
        validate_config(config)


@pytest.mark.parametrize("days", [(1, 2, 3, 4), (2, 3, 4)])
def test_a_history_is_read_once_to_compute_its_changes(spark, tmp_path, days):
    """Collecting the snapshot dates from the rows doubled the cost of the load.

    Ordering those dates also made Spark warn about a window without partitions.
    """
    schema = "id int, city string, snapshot_date string"
    rows = [
        (key, city, f"2024-01-0{day}")
        for day, cities in enumerate(["AB", "A", "AC", "DC"], start=1)
        for key, city in enumerate(cities)
    ]
    path = str(tmp_path / "source")
    source = spark.createDataFrame(rows, schema)
    source.filter(f.col("snapshot_date") >= f"2024-01-0{days[0]}").write.parquet(path)
    target = None
    if days[0] == 2:
        first = spark.createDataFrame([r for r in rows if r[2] == "2024-01-01"], schema)
        target = SCD2Loader(spark).transform(first, "id").drop("upsert_flag")
    changes = SCD2Loader(spark).transform(spark.read.parquet(path), "id", df_tgt=target)
    plan = changes._jdf.queryExecution().executedPlan().toString()
    assert plan.count("FileScan parquet") == 1
    assert "Exchange SinglePartition" not in plan
    versions = [
        (r.id, r.city, r.valid_from.day, r.valid_until.day, r.delete_flag)
        for r in changes.collect()
    ]
    assert sorted(versions) == [
        (0, "A", 1, 4, False),
        (0, "D", 4, 31, False),
        (1, "B", 1, 2, True),
        (1, "C", 3, 31, False),
    ]


def dated(spark, *snapshots):
    """One union of (keys, date expression) pairs."""
    parts = [
        spark.createDataFrame([(key,) for key in keys], "id string").withColumn(
            "snapshot_date", f.expr(f"CAST({date} AS TIMESTAMP)")
        )
        for keys, date in snapshots
    ]
    df = parts[0]
    for part in parts[1:]:
        df = df.union(part)
    return df


def deleted(changes):
    return sorted(r.id for r in changes.collect() if r.delete_flag)


@pytest.mark.parametrize(
    "snapshots",
    [
        [("AB", "'2024-01-01'"), ("A", "now()"), ("AB", "'2099-01-01'")],
        [("AB", "'2024-01-01'"), ("A", "now()")],
        [("AB", "'2024-01-01'"), ("AB", "'2024-01-02'"), ("A", "now()")],
    ],
)
def test_the_current_time_can_be_one_of_several_snapshots(spark, snapshots):
    """Spark evaluates it again after the source was validated."""
    assert deleted(SCD2Loader(spark).transform(dated(spark, *snapshots), "id")) == ["B"]


@pytest.mark.parametrize("earlier", [1, 2])
def test_dates_that_change_after_validation_are_rejected(spark, earlier):
    """Otherwise every key would look deleted."""
    fixed = [("AB", f"'2024-01-0{day}'") for day in range(1, earlier + 1)]
    source = dated(spark, *fixed, ("AB", "now() - INTERVAL 1 DAY"))
    changes = SCD2Loader(spark).transform(source, "id")
    with pytest.raises(Exception, match="other values than when the source"):
        changes.collect()


@pytest.mark.parametrize("limit", [10_000, 2])
@pytest.mark.parametrize(
    "dates",
    [
        [
            "2024-01-01 00:00:00.000001",
            "2024-01-01 00:00:00.000002",
            "2024-01-01 00:00:00.000003",
        ],
        ["1900-01-01 00:00:00.5", "1969-12-31 23:59:59.999999", "1970-01-01 00:00:00"],
        # Two different times that both read 02:30 in Amsterdam
        [
            "2024-10-27 00:30:00+00:00",
            "2024-10-27 01:30:00+00:00",
            "2024-10-28 00:00:00+00:00",
        ],
    ],
)
def test_exact_dates_of_deletions(spark, monkeypatch, dates, limit):
    """B is missing from the second snapshot, with and without collected dates."""
    monkeypatch.setattr("loadx.scd2.transforms.MAX_COLLECTED_SNAPSHOTS", limit)
    zone = spark.conf.get("spark.sql.session.timeZone")
    spark.conf.set("spark.sql.session.timeZone", "Europe/Amsterdam")
    try:
        first, second, third = (f"'{date}'" for date in dates)
        source = dated(spark, ("AB", first), ("A", second), ("AB", third))
        changes = SCD2Loader(spark).transform(source, "id")
        to_micros = "unix_micros(CAST({} AS TIMESTAMP))"
        rows = changes.filter("id = 'B'").selectExpr(
            f"unix_micros(valid_from) = {to_micros.format(first)} AS starts_first",
            f"unix_micros(valid_until) = {to_micros.format(second)} AS ends_second",
            f"unix_micros(valid_from) = {to_micros.format(third)} AS starts_third",
            "delete_flag",
        )
        assert sorted(map(tuple, rows.collect())) == [
            (False, False, True, False),
            (True, True, False, True),
        ]
        assert changes.filter("id = 'A'").count() == 1
    finally:
        spark.conf.set("spark.sql.session.timeZone", zone)


def test_a_snapshot_is_read_once_to_compute_its_changes(spark, tmp_path):
    """Reading a large source again for each step dominated the load time."""
    path = str(tmp_path / "source")
    spark.createDataFrame(
        [(1, "A", "2024-01-02"), (2, "B", "2024-01-02")],
        "id int, city string, snapshot_date string",
    ).write.parquet(path)
    target = SCD2Loader(spark).transform(
        spark.createDataFrame(
            [(1, "X", "2024-01-01"), (3, "C", "2024-01-01")],
            "id int, city string, snapshot_date string",
        ),
        "id",
    )
    changes = SCD2Loader(spark).transform(
        spark.read.parquet(path), "id", df_tgt=target.drop("upsert_flag")
    )
    plan = changes._jdf.queryExecution().executedPlan().toString()
    assert plan.count("FileScan parquet") == 1
    assert {(r.id, r.city, r.upsert_flag) for r in changes.collect()} == {
        (1, "X", "U"),
        (1, "A", "I"),
        (2, "B", "I"),
        (3, "C", "U"),
    }
