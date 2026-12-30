from __future__ import annotations

import inspect
from collections import Counter

import pytest

import loadx
from loadx import AppendLoader, CDCLoader, OverwriteLoader, SCD1Loader, SCD2Loader
from loadx.exceptions import (
    ConfigurationError,
    DataValidationError,
    EmptyDataExceptionError,
)


def frame(spark, *rows):
    return spark.createDataFrame(list(rows), "id int, v string")


def dated(spark, *rows):
    return spark.createDataFrame(list(rows), "id int, v string, snapshot_date string")


def feed(spark, *rows):
    return spark.createDataFrame(
        list(rows), "id int, v string, seq string, op string"
    ).selectExpr("id", "v", "to_timestamp(seq) AS seq", "op")


def rows(df):
    """Rows without the time of the load, which differs between two runs."""
    return Counter(tuple(r) for r in df.drop("insert_date", "_change_type").collect())


def latest_version(spark, table):
    """Any write, also of a table property, adds a version."""
    return spark.sql(f"DESCRIBE HISTORY {table} LIMIT 1").first().version


def check(spark, table, preview, load, expected, keys=()):
    """Preview, load the same, and compare the preview with what the load did.

    `keys` identify a stored row, to find the old values of updated rows.
    """
    exists = spark.catalog.tableExists(table)
    before = rows(spark.table(table)) if exists else Counter()
    version = latest_version(spark, table) if exists else None
    changes = preview()
    names = changes.drop("insert_date", "_change_type").columns
    inserted, updated, deleted = (
        rows(changes.filter(f"_change_type = '{kind}'"))
        for kind in ("insert", "update", "delete")
    )
    assert spark.catalog.tableExists(table) == exists
    if exists:
        assert latest_version(spark, table) == version

    summary = load()
    types = [(c.name, c.dataType) for c in summary.table.schema.fields]
    assert [(c.name, c.dataType) for c in changes.schema.fields[1:]] == types
    counts = tuple(sum(c.values()) for c in (inserted, updated, deleted))
    assert counts == expected
    assert (summary.rows_inserted, summary.rows_updated) == counts[:2]
    assert summary.rows_deleted in (None, counts[2])

    def key(row):
        return tuple(row[names.index(k)] for k in keys)

    replaced = {key(row) for row in updated}
    old = Counter({r: n for r, n in before.items() if updated and key(r) in replaced})
    assert sum(old.values()) == counts[1]
    assert not deleted - before
    assert rows(summary.table) == before - old - deleted + inserted + updated


def test_append(spark, table):
    loader = AppendLoader(spark)
    for source in (
        frame(spark, (1, "a"), (1, "a")),
        frame(spark, (2, "b"), (1, "a")).select("v", "id"),
    ):
        check(
            spark,
            table,
            lambda source=source: loader.preview(source, table),
            lambda source=source: loader.load(source, table),
            (source.count(), 0, 0),
        )


@pytest.mark.parametrize(
    ("condition", "new", "expected"),
    [
        (None, [(1, "a"), (9, "z")], (2, 0, 3)),
        ("id = 1", [(1, "x"), (1, "y")], (2, 0, 1)),
    ],
)
def test_overwrite(spark, table, condition, new, expected):
    loader = OverwriteLoader(spark)
    loader.load(frame(spark, (1, "a"), (2, "b"), (3, "c")), table)
    source = frame(spark, *new)
    check(
        spark,
        table,
        lambda: loader.preview(source, table, replace_where=condition),
        lambda: loader.load(source, table, replace_where=condition),
        expected,
    )


def test_scd1(spark, table):
    loader = SCD1Loader(spark)
    steps = [
        ([(1, "a"), (2, "b")], (2, 0, 0)),
        ([(1, "a"), (2, None), (3, "c")], (1, 1, 0)),
        ([(1, "a"), (2, None), (3, "c")], (0, 0, 0)),
    ]
    for new, expected in steps:
        source = frame(spark, *new)
        check(
            spark,
            table,
            lambda source=source: loader.preview(source, table, "id"),
            lambda source=source: loader.load(source, table, "id"),
            expected,
            ("id",),
        )


def test_scd1_skips_older_rows(spark, table):
    loader = SCD1Loader(spark)
    first = dated(spark, (1, "a", "2024-01-05"), (2, "b", "2024-01-05"))
    loader.load(first, table, "id", "snapshot_date")
    source = dated(spark, (1, "old", "2024-01-01"), (2, "new", "2024-01-09"))
    check(
        spark,
        table,
        lambda: loader.preview(source, table, "id", "snapshot_date"),
        lambda: loader.load(source, table, "id", "snapshot_date"),
        (0, 1, 0),
        ("id",),
    )


def test_table_with_only_keys(spark, table):
    loader = SCD1Loader(spark)
    loader.load(frame(spark, (1, "a")).select("id"), table, "id")
    source = frame(spark, (1, "a"), (2, "b")).select("id")
    check(
        spark,
        table,
        lambda: loader.preview(source, table, "id"),
        lambda: loader.load(source, table, "id"),
        (1, 0, 0),
        ("id",),
    )


@pytest.mark.parametrize(
    "options",
    [
        {},
        {"validity_type": "date", "validity_end": "inclusive"},
        {"enable_latest_record_flag": True},
    ],
)
def test_scd2(spark, table, options):
    loader = SCD2Loader(spark)
    steps = [
        ([(1, "a"), (2, "b"), (3, "c")], (3, 0, 0)),
        ([(1, "x"), (3, "c"), (4, "d")], (2, 2, 0)),
        ([(1, "x"), (3, "c"), (4, "d")], (0, 0, 0)),
    ]
    for day, (new, expected) in enumerate(steps, 1):
        source = dated(spark, *((*row, f"2024-01-0{day}") for row in new))
        check(
            spark,
            table,
            lambda source=source: loader.preview(source, table, "id", **options),
            lambda source=source: loader.load(source, table, "id", **options),
            expected,
            ("id", "valid_from"),
        )
    # The previewed date of a load without changes must not be recorded either
    late = dated(spark, (1, "x", "2024-01-02"))
    with pytest.raises(Exception, match="older than target"):
        loader.preview(late, table, "id", **options)


@pytest.mark.parametrize(
    ("strategy", "expected"), [("scd1", (1, 1, 1)), ("scd2", (2, 2, 0))]
)
def test_change_feed(spark, table, strategy, expected):
    loader = CDCLoader(spark)
    preview = getattr(loader, f"preview_{strategy}")
    load = getattr(loader, f"load_{strategy}")
    first = feed(spark, (1, "a", "2024-01-02", "I"), (2, "b", "2024-01-02", "I"))
    # The delete carries no values, key 3 is new and the change of key 1 is newer
    second = feed(
        spark,
        (1, "x", "2024-01-03", "U"),
        (2, None, "2024-01-03", "D"),
        (3, "c", "2024-01-03", "I"),
        (4, None, "2024-01-03", "D"),
    )
    steps = [(first, (2, 0, 0)), (second, expected), (second, (0, 0, 0))]
    for source, counts in steps:
        check(
            spark,
            table,
            lambda source=source: preview(source, table, "id", "seq"),
            lambda source=source: load(source, table, "id", "seq"),
            counts,
            ("id",) if strategy == "scd1" else ("id", "valid_from"),
        )
    conflict = feed(spark, (1, "other", "2024-01-03", "U"))
    if strategy == "scd1":
        with pytest.raises(DataValidationError, match="same sequence"):
            preview(conflict, table, "id", "seq")


def test_scd2_table_with_date_columns(spark, table):
    loader = SCD2Loader(spark)
    first = dated(spark, (1, "a", "2024-01-01"))
    loader.load(first, table, "id", validity_type="date")
    source = dated(spark, (1, "b", "2024-01-02"))
    check(
        spark,
        table,
        lambda: loader.preview(source, table, "id"),
        lambda: loader.load(source, table, "id"),
        (1, 1, 0),
        ("id", "valid_from"),
    )


@pytest.mark.parametrize("loader", [AppendLoader, OverwriteLoader])
@pytest.mark.parametrize(
    ("stored", "new"),
    [
        ("7", "CAST(8 AS SMALLINT)"),
        ("7", "8L"),
        ("7L", "8"),
        ("'001'", "2"),
        ("7", "'8'"),
        ("map('a', 1)", "map('b', CAST(NULL AS INT))"),
        ("'a'", "NULL"),
        ("named_struct('a', 1, 'b', 'x')", "named_struct('b', 'y', 'A', 2)"),
        ("named_struct('a', 1, 'b', 'x')", "named_struct('a', 2)"),
        (
            "array(named_struct('a', 1, 'b', 'x'))",
            "array(named_struct('b', 'y', 'a', 2), NULL)",
        ),
    ],
)
def test_types_that_fit(spark, table, loader, stored, new):
    spark.sql(f"CREATE TABLE {table} USING DELTA AS SELECT 1 AS id, {stored} AS v")
    source = spark.sql(f"SELECT 2 AS id, {new} AS v")
    changes = loader(spark).preview(source, table)
    loader(spark).load(source, table)
    expected = spark.table(table).filter("id = 2")
    # Structs cannot be hashed, so compare their text
    text = "to_json(struct(v)) AS v"
    assert (
        changes.filter("_change_type = 'insert'").selectExpr(text).collect()
        == expected.selectExpr(text).collect()
    )
    types = [df.schema["v"].dataType.simpleString() for df in (changes, expected)]
    assert types[0] == types[1]


@pytest.mark.parametrize(
    ("loader", "options"),
    [
        (AppendLoader, {}),
        (OverwriteLoader, {}),
        (OverwriteLoader, {"replace_where": "id = 1"}),
    ],
)
@pytest.mark.parametrize(
    ("stored", "new"),
    [
        ("1", "2.7D"),
        ("1", "3000000000"),
        ("1", "'x'"),
        ("CAST(1 AS SMALLINT)", "70000"),
        ("DATE'2024-01-01'", "TIMESTAMP'2024-01-02 03:00:00'"),
        ("named_struct('a', 1)", "named_struct('a', 2, 'c', 3)"),
        ("map('a', 1)", "map('a', 'x')"),
    ],
)
def test_values_that_do_not_fit(spark, table, loader, options, stored, new):
    spark.sql(f"CREATE TABLE {table} USING DELTA AS SELECT 1 AS id, {stored} AS v")
    source = spark.sql(f"SELECT 1 AS id, {new} AS v")
    for run in (loader(spark).preview, loader(spark).load):
        with pytest.raises(DataValidationError, match="do not (match|fit)"):
            run(source, table, **options)
    assert latest_version(spark, table) == 0


def test_rejected_changes_do_not_add_columns(spark, table):
    loader = CDCLoader(spark)
    loader.load_scd1(feed(spark, (1, "a", "2024-01-02", "I")), table, "id", "seq")
    source = feed(spark, (1, "b", "2024-01-02", "U")).selectExpr("*", "1 AS n")
    for run in (loader.preview_scd1, loader.load_scd1):
        with pytest.raises(DataValidationError, match="same sequence"):
            run(source, table, "id", "seq", add_new_columns=True)
        assert spark.table(table).columns == ["id", "v", "seq"]


def test_new_columns_are_previewed_but_not_added(spark, table):
    loader = SCD1Loader(spark)
    loader.load(frame(spark, (1, "a")), table, "id")
    source = frame(spark, (1, "a"), (2, "b")).selectExpr("*", "id * 10 AS `n.o`")
    changes = loader.preview(source, table, "id", add_new_columns=True)
    assert changes.columns == ["_change_type", "id", "v", "n.o"]
    assert rows(changes) == Counter([(1, "a", 10), (2, "b", 20)])
    assert spark.table(table).columns == ["id", "v"]
    for other in (AppendLoader(spark), OverwriteLoader(spark)):
        assert "n.o" in other.preview(source, table, add_new_columns=True).columns
        assert spark.table(table).columns == ["id", "v"]


def test_preview_runs_the_checks_of_the_load(spark, table):
    source = frame(spark, (1, "a"), (1, "b"))
    with pytest.raises(DataValidationError):
        SCD1Loader(spark).preview(source, table, "id")
    with pytest.raises(EmptyDataExceptionError):
        OverwriteLoader(spark).preview(frame(spark), table)
    with pytest.raises(ConfigurationError):
        AppendLoader(spark).preview(source, "a..b")
    reserved = frame(spark, (1, "a")).withColumnRenamed("v", "_change_type")
    with pytest.raises(DataValidationError, match="_change_type"):
        AppendLoader(spark).preview(reserved, table)


def test_source_read_from_the_table_itself(spark, table):
    loader = SCD1Loader(spark)
    loader.load(frame(spark, (1, "a"), (2, "b")), table, "id")
    source = spark.table(table).selectExpr("id", "IF(id = 1, 'x', v) AS v")
    changes = loader.preview(source, table, "id")
    assert [tuple(r) for r in changes.collect()] == [("update", 1, "x")]


def test_decorated_table(spark, table):
    @loadx.table(
        name=table, write_strategy="cdc_scd1", primary_key="id", sequence_columns="seq"
    )
    def current(action, value):
        return feed(spark, (1, value, "2024-01-02", action))

    changes = current.preview(action="I", value="a")
    assert [r["_change_type"] for r in changes.collect()] == ["insert"]
    assert not spark.catalog.tableExists(table)
    assert current.load(action="I", value="a").rows_inserted == 1


@pytest.mark.parametrize(
    ("loader", "load", "preview"),
    [
        (AppendLoader, "load", "preview"),
        (OverwriteLoader, "load", "preview"),
        (SCD1Loader, "load", "preview"),
        (SCD2Loader, "load", "preview"),
        (CDCLoader, "load_scd1", "preview_scd1"),
        (CDCLoader, "load_scd2", "preview_scd2"),
    ],
)
def test_same_parameters(loader, load, preview):
    parameters = [
        list(inspect.signature(getattr(loader, name)).parameters.values())
        for name in (load, preview)
    ]
    assert parameters[0] == parameters[1]
