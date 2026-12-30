"""Table.generate_sql() must write the same Delta table as Table.load()."""

from __future__ import annotations

import random
from decimal import Decimal
from uuid import uuid4

import pytest

import loadx
from loadx.exceptions import ConfigurationError, DataValidationError
from loadx.utils.delta import quote_identifier
from loadx.utils.pipeline import literal

ROWS = "id int, `it's` string, v decimal(6,2), d string"
FEED = "op string, id int, v string, at string, pos int"


class Pair:
    """Loads each batch into one table with load() and another with generated SQL."""

    def __init__(self, spark, strategy, schema, options):
        self.spark = spark
        self.schema = schema
        suffix = uuid4().hex
        self.expected = self.declare(f"py_{suffix}", strategy, options)
        self.actual = self.declare(f"sql_{suffix}", strategy, options)

    def declare(self, name, strategy, options):
        declare = loadx.table(name=name, write_strategy=strategy, **options)
        return declare(lambda rows: self.frame(rows))

    def frame(self, rows):
        """The rows as a SQL step, which a script can contain."""
        fields = self.spark.createDataFrame([], self.schema).schema.fields
        columns = ", ".join(
            f"CAST(col{i} AS {field.dataType.simpleString()}) AS {quote_identifier(field.name)}"
            for i, field in enumerate(fields, start=1)
        )
        values = [f"({', '.join(map(literal, row))})" for row in rows]
        where = "" if rows else " WHERE false"
        nulls = f"({', '.join(['NULL'] * len(fields))})"
        return self.spark.sql(
            f"SELECT {columns} FROM VALUES {', '.join(values or [nulls])}{where}"
        )

    def script(self, rows):
        return self.actual.generate_sql(rows)

    def run(self, rows):
        for statement in self.script(rows).statements:
            self.spark.sql(statement).collect()

    def load(self, rows):
        """Compare preview and result with load()."""
        exists = self.spark.catalog.tableExists(self.actual.name)
        if exists and not self.actual.write_strategy.endswith("scd2"):
            preview = self.spark.sql(self.script(rows).preview)
            assert content(preview) == content(self.expected.preview(rows))
        self.run(rows)
        table = self.expected.load(rows).table
        actual = self.spark.table(self.actual.name)
        assert actual.dtypes == table.dtypes
        assert content(actual) == content(table)

    def rejects(self, rows, message):
        before = content(self.spark.table(self.actual.name))
        script = self.script(rows)
        for statement in (script.write, script.preview):
            with pytest.raises(Exception, match=f"loadx: .*{message}"):
                self.spark.sql(statement).collect()
        assert content(self.spark.table(self.actual.name)) == before


def content(df):
    return sorted(
        repr(sorted(r.asDict().items())) for r in df.drop("insert_date").collect()
    )


@pytest.fixture
def pair(spark):
    created = []

    def create(strategy, schema=ROWS, **options):
        created.append(Pair(spark, strategy, schema, options))
        return created[-1]

    yield create
    for item in created:
        for table in (item.expected, item.actual):
            spark.sql(f"DROP TABLE IF EXISTS {table.name}")


def row(key, name, day=1, v=None):
    return (key, name, v, f"2024-01-{day:02d}")


def test_append(pair):
    tables = pair("append")
    tables.load([row(1, "A"), row(1, "A")])
    tables.load([row(1, "A"), row(2, None)])
    tables.load([])


@pytest.mark.parametrize("replace_where", [None, "d = '2024-01-02' OR id = 9"])
def test_overwrite(pair, replace_where):
    tables = pair("overwrite", replace_where=replace_where)
    tables.load([row(1, "A", 2), row(9, "B", 1)])
    tables.load([row(3, "C", 2), row(3, "C", 2)])
    tables.rejects([], "Source is empty")


def test_overwrite_keeps_rows_outside_the_slice(spark, pair):
    tables = pair("overwrite", replace_where="d = '2024-01-02'")
    tables.load([row(1, "A", 2)])
    for table in (tables.expected, tables.actual):
        spark.sql(f"INSERT INTO {table.name} VALUES (5, 'kept', 1, '2024-01-01')")
    tables.load([row(2, "B", 2)])
    assert spark.table(tables.actual.name).count() == 2
    tables.rejects([row(2, "B", 3)], "do not match replace_where")
    # A script from before the change would put values in the wrong columns.
    script = tables.script([row(2, "B", 2)])
    spark.sql(f"ALTER TABLE {tables.actual.name} ADD COLUMNS (z int)")
    with pytest.raises(Exception, match="Generate it again|columns"):
        spark.sql(script.write).collect()


def test_overwrite_replaces_every_partition(spark, pair):
    tables = pair("overwrite", schema="v string, p int")
    for table in (tables.expected, tables.actual):
        spark.sql(
            f"CREATE TABLE {table.name} (v string, p int) USING delta PARTITIONED BY (p)"
        )
    tables.load([("old", 1), ("old", 2)])
    spark.conf.set("spark.sql.sources.partitionOverwriteMode", "dynamic")
    try:
        tables.load([("new", 1)])
    finally:
        spark.conf.unset("spark.sql.sources.partitionOverwriteMode")


@pytest.mark.parametrize(
    ("strategy", "options"), [("append", {}), ("scd1", {"primary_key": "id"})]
)
def test_other_columns_in_the_table_are_rejected(spark, pair, strategy, options):
    tables = pair(strategy, **options)
    tables.load([row(1, "A")])
    spark.sql(f"ALTER TABLE {tables.actual.name} ADD COLUMNS (z int)")
    with pytest.raises(DataValidationError, match="Missing in source"):
        tables.script([row(1, "A")])


def test_names_of_the_script_cannot_be_the_table(spark):
    @loadx.table(name="loadx_input", write_strategy="scd1", primary_key="id")
    def rows():
        return spark.sql("SELECT 1 AS id")

    with pytest.raises(ConfigurationError, match="reserved for a step"):
        rows.generate_sql()


def test_overwrite_uses_the_order_of_the_table(spark, pair):
    tables = pair("overwrite", schema="b string, a string", replace_where="true")
    for table in (tables.expected, tables.actual):
        spark.sql(f"CREATE TABLE {table.name} (a string, b string) USING delta")
    tables.load([("in b", "in a")])


def test_scd1(pair):
    tables = pair("scd1", primary_key="id")
    tables.load([row(1, "A"), row(2, "B"), row(2, "B")])
    tables.load([row(1, "C"), row(2, "B"), row(3, None)])
    tables.load([row(3, "D")])
    tables.rejects([], "Source is empty")
    tables.rejects([row(None, "A")], "nulls in business keys")
    tables.rejects([row(1, "A"), row(1, "B")], "different rows for the same")


def test_scd1_newest_row(pair):
    tables = pair("scd1", primary_key=["id"], date_column="d")
    tables.load([row(1, "A", 1), row(1, "B", 5), row(2, "A", 3)])
    # Older, equal and newer than the stored rows.
    tables.load([row(1, "old", 4), row(2, "same day", 3), row(3, "C", 1)])
    tables.load([row(1, "C", 6), row(1, "D", 7)])
    tables.rejects([(1, "A", None, "x")], "not timestamps")
    tables.rejects([row(1, "A", 8), row(1, "B", 8)], "newest d")


def test_scd1_with_keys_only(pair):
    tables = pair("scd1", schema="a int, b int", primary_key=["a", "b"])
    tables.load([(1, 1)])
    tables.load([(1, 1), (1, 2)])


def test_duplicate_target_keys_are_rejected(spark, pair):
    tables = pair("scd1", primary_key="id")
    tables.run([row(1, "A")])
    spark.sql(f"INSERT INTO {tables.actual.name} TABLE {tables.actual.name}")
    tables.rejects([row(1, "B")], "Target has more than one row")


@pytest.mark.parametrize(
    ("strategy", "options"),
    [("append", {}), ("overwrite", {}), ("scd1", {"primary_key": "id"})],
)
def test_other_types_are_rejected(pair, strategy, options):
    tables = pair(strategy, schema="id int, v int", **options)
    tables.run([(1, 1)])
    tables.schema = "id int, v string"
    tables.rejects([(1, "x")], "other types")


SEQUENCE = {"primary_key": "id", "sequence_columns": ["at", "pos"]}


def change(op, key, v, day, pos=0):
    return (op, key, v, f"2024-01-{day:02d}", pos)


@pytest.mark.parametrize(
    ("strategy", "options"),
    [
        ("cdc_scd1", {}),
        ("cdc_scd1", {"non_copy_fields": ["v"]}),
        ("cdc_scd2", {}),
        ("cdc_scd2", {"enable_latest_record_flag": True, "validity_type": "date"}),
        ("cdc_scd2", {"validity_end": "inclusive", "ignore_columns": ["v"]}),
    ],
)
def test_change_feeds(pair, strategy, options):
    tables = pair(strategy, schema=FEED, **SEQUENCE, **options)
    tables.load(
        [change("c", 1, "A", 1), change("U", 1, "B", 2), change("c", 2, "A", 1)]
    )
    tables.load(
        [change("d", 1, "B", 3), change("u", 2, "A", 3), change("d", 7, None, 3)]
    )
    # Key 1 comes back on the day it was deleted, and key 2 gets an older change.
    tables.load([change("c", 1, "C", 3, 1), change("u", 2, "old", 2)])
    tables.load([change("u", 1, "D", 5, 2), change("u", 1, "E", 5, 3)])
    tables.load([change("u", 1, "E", 5, 3), change("update_preimage", 1, "x", 9)])
    tables.load([])


@pytest.mark.parametrize("strategy", ["cdc_scd1", "cdc_scd2"])
def test_change_feeds_for_random_histories(pair, strategy):
    rng = random.Random(3)
    tables = pair(strategy, schema=FEED, **SEQUENCE)
    for position in range(0, 30, 10):
        tables.load(
            [
                change(
                    rng.choice("uud"),
                    rng.randint(1, 4),
                    rng.choice("AB"),
                    day,
                    position + i,
                )
                for i in range(10)
                # Two days per batch, never shared with another batch
                for day in [position // 5 + 1 + i // 5]
            ]
        )


@pytest.mark.parametrize("strategy", ["cdc_scd1", "cdc_scd2"])
def test_invalid_changes_are_rejected(pair, strategy):
    tables = pair(strategy, schema=FEED, **SEQUENCE)
    tables.load([change("c", 1, "A", 2)])
    tables.rejects([change("x", 1, "A", 3)], "Unknown values in operation column")
    tables.rejects([change("u", None, "A", 3)], "nulls in business keys")
    tables.rejects(
        [change("u", 1, "A", 3), change("u", 1, "B", 3)], "same business key and seq"
    )
    tables.rejects([change("u", 1, "B", 2)], "differ from the stored")
    tables.rejects([change("d", 1, None, 2)], "differ from the stored")


def test_change_feed_after_snapshots(spark, pair):
    tables = pair("cdc_scd2", schema=FEED, **SEQUENCE)
    for day in (
        1,
        5,
    ):  # The second snapshot changes nothing, so only its date is known.
        snapshot = spark.createDataFrame(
            [(1, "A", f"2024-01-{day:02d}")], "id int, v string, at string"
        )
        for table in (tables.expected, tables.actual):
            loadx.SCD2Loader(spark).load(snapshot, table.name, "id", date_column="at")
    tables.load([change("u", 1, "skipped", 3), change("u", 1, "B", 6)])


def test_scd2_reads_columns_from_the_source(pair):
    tables = pair("scd2", primary_key="id", date_column="d", non_copy_fields=["v"])
    tables.load([row(1, "A", 1), row(2, "B", 1)])
    tables.load([row(1, "C", 2, Decimal(5))])


@pytest.mark.parametrize(
    ("strategy", "options", "error"),
    [
        ("append", {"add_new_columns": True}, ConfigurationError),
        ("scd2", {"primary_key": "id", "max_delete_fraction": 0}, ConfigurationError),
        ("scd1", {"primary_key": "missing"}, DataValidationError),
        ("scd2", {"primary_key": "id", "non_copy_fields": ["x"]}, DataValidationError),
        ("cdc_scd1", {**SEQUENCE, "non_copy_fields": ["x"]}, DataValidationError),
        ("overwrite", {"replace_where": " "}, ConfigurationError),
    ],
)
def test_invalid_declarations(pair, strategy, options, error):
    schema = FEED if strategy.startswith("cdc") else ROWS
    with pytest.raises(error):
        pair(strategy, schema=schema, **options).script([])


def test_script_lists_all_statements_in_order(pair):
    script = pair("append").script([])
    text = str(script)
    assert text.index(script.create_table) < text.index(script.write)
    assert script.statements == [script.create_table, script.write]


@pytest.mark.parametrize("source_type", ["full", "incremental"])
def test_columns_after_the_snapshot_date(pair, source_type):
    tables = pair(
        "scd2",
        "id int, d string, v string",
        primary_key="id",
        date_column="d",
        source_type=source_type,
    )
    tables.load([(1, "2024-01-01", "a"), (2, "2024-01-01", "b")])
    tables.load([(1, "2024-01-02", "c"), (3, "2024-01-02", "d")])
