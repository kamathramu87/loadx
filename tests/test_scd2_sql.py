"""Generated SQL must produce the same Delta table as SCD2Loader.load()."""

from __future__ import annotations

import random
from datetime import datetime, timezone
from uuid import uuid4

import pytest

from loadx import SCD2ColumnNames, SCD2Loader, SourceType, generate_scd2_sql
from loadx.exceptions import (
    BusinessKeysEmptyError,
    ConfigurationError,
    DataValidationError,
)

SCHEMA = (
    "id int, `it's-a-city` string, score double, noted timestamp, snapshot_date string"
)
COLUMNS = ["id", "it's-a-city", "score", "noted", "snapshot_date"]
NOTED = datetime(2024, 1, 1, 12, 30)


class Dimension:
    """Loads each batch into one table with load() and another with generated SQL."""

    def __init__(self, spark, **options):
        self.spark = spark
        self.options = {"business_keys": "id", **options}
        suffix = uuid4().hex
        self.source = f"src_{suffix}"
        self.expected = f"py_{suffix}"
        self.actual = f"sql_{suffix}"

    def script(self, rows, schema=SCHEMA):
        df = self.spark.createDataFrame(rows, schema)
        df.createOrReplaceTempView(self.source)
        return generate_scd2_sql(self.source, self.actual, df.columns, **self.options)

    def run_sql(self, rows, schema=SCHEMA):
        for statement in self.script(rows, schema).statements:
            self.spark.sql(statement).collect()

    def load(self, rows):
        self.run_sql(rows)
        df = self.spark.createDataFrame(rows, SCHEMA)
        SCD2Loader(self.spark).load(df, self.expected, **self.options)
        assert self.rows(self.actual) == self.rows(self.expected)

    def rows(self, table):
        insert_date = SCD2ColumnNames().insert_date
        return sorted(map(repr, self.spark.table(table).drop(insert_date).collect()))

    def drop(self):
        self.spark.catalog.dropTempView(self.source)
        for table in (self.expected, self.actual):
            self.spark.sql(f"DROP TABLE IF EXISTS {table}")


@pytest.fixture
def dimension(spark):
    created = []

    def create(**options):
        created.append(Dimension(spark, **options))
        return created[-1]

    yield create
    for item in created:
        item.drop()


def row(key, city, day, score=1.0):
    return (key, city, score, NOTED, f"2024-01-{day:02d}")


OPTIONS = {
    "default": {},
    "incremental": {"source_type": SourceType.INCREMENTAL},
    "null_open_end_and_no_hashed_columns": {
        "open_end_date": None,
        "ignore_columns": ["it's-a-city", "score", "noted"],
    },
    "aware_open_end_and_ignored_column": {
        "open_end_date": datetime(2999, 1, 1, tzinfo=timezone.utc),
        "ignore_columns": ["score"],
    },
    "renamed": {
        "scd_columns": {
            "valid_from": "eff-from",
            "valid_until": "eff-to",
            "active_flag": "is_current",
            "delete_flag": "gone",
            "row_hash": "digest",
            "latest_record_flag": "newest",
        },
        "enable_latest_record_flag": True,
    },
    "dates": {"validity_type": "date"},
    "dates_with_inclusive_end": {
        "validity_type": "date",
        "validity_end": "inclusive",
        "open_end_date": datetime(9999, 12, 31, 23, 59, 59),
        "enable_latest_record_flag": True,
    },
    "timestamps_with_inclusive_end": {
        "validity_end": "inclusive",
        "open_end_date": None,
        "enable_latest_record_flag": True,
    },
}


@pytest.mark.parametrize("options", OPTIONS.values(), ids=OPTIONS)
def test_matches_load(dimension, options):
    dim = dimension(**options)
    dim.load([row(1, "A", 1), row(2, "B", 1), row(3, None, 1), row(3, None, 1)])
    # Changed, deleted and new keys; key 3 changes only its score.
    dim.load([row(1, "C", 2), row(3, None, 2, score=2.0), row(4, "D", 2)])
    # Several snapshots at once, with key 2 reappearing and key 4 leaving and returning.
    dim.load([row(1, "C", 3), row(2, "B", 3), row(4, "D", 4), row(1, "A", 4)])
    # Nothing changes, then the same date is corrected.
    dim.load([row(1, "A", 6), row(4, "D", 6)])
    dim.load([row(1, "Z", 6), row(4, "D", 6)])
    dim.load([row(1, "Z", 6), row(4, "D", 6)])


@pytest.mark.parametrize("source_type", list(SourceType))
def test_matches_load_for_random_histories(dimension, source_type):
    rng = random.Random(7)
    dim = dimension(source_type=source_type, enable_latest_record_flag=True)
    day = 1
    for _ in range(4):
        batch = []
        for _ in range(rng.randint(1, 3)):
            keys = rng.sample(range(8), rng.randint(1, 8))
            batch += [row(k, rng.choice(["A", "B", None]), day) for k in keys]
            day += 1
        dim.load(batch)


def test_composite_key(dimension):
    dim = dimension(business_keys=["id", "it's-a-city"])
    dim.load([row(1, "A", 1), row(1, "B", 1)])
    dim.load([row(1, "A", 2, score=5.0)])


@pytest.mark.parametrize(
    ("rows", "message"),
    [
        ([], "Source is empty"),
        ([row(None, "A", 5)], "nulls in business keys"),
        ([(1, "A", 1.0, NOTED, "not a date")], "not timestamps"),
        ([row(1, "A", 5), row(1, "B", 5)], "different rows for the same"),
        ([row(1, "A", 1)], "older than the target"),
    ],
)
def test_invalid_source_is_rejected(spark, dimension, rows, message):
    dim = dimension()
    dim.run_sql([row(1, "A", 2)])
    before = dim.rows(dim.actual)
    script = dim.script(rows)
    with pytest.raises(Exception, match=f"loadx: .*{message}"):
        spark.sql(script.merge).collect()
    with pytest.raises(Exception, match=f"loadx: .*{message}"):
        spark.sql(script.preview).collect()
    assert dim.rows(dim.actual) == before


def test_unsupported_date_type_is_rejected(dimension):
    with pytest.raises(Exception, match="must be a date"):
        dimension().run_sql([(1, 5)], "id int, snapshot_date int")


def test_changed_open_end_date_is_rejected(dimension):
    dim = dimension()
    dim.run_sql([row(1, "A", 1)])
    dim.options["open_end_date"] = datetime(2999, 12, 31)
    with pytest.raises(Exception, match="not the open end date"):
        dim.run_sql([row(1, "A", 2)])


def test_duplicate_active_target_rows_are_rejected(spark, dimension):
    dim = dimension()
    dim.run_sql([row(1, "A", 1)])
    spark.sql(f"INSERT INTO {dim.actual} SELECT * FROM {dim.actual}")
    with pytest.raises(Exception, match="more than one active row"):
        dim.run_sql([row(1, "A", 2)])


@pytest.mark.parametrize(
    ("options", "message"),
    [
        ({"validity_type": "date"}, "has a time of day"),
        ({"validity_end": "inclusive"}, "has fractions of a second"),
    ],
)
def test_too_precise_dates_are_rejected(dimension, options, message):
    with pytest.raises(Exception, match=message):
        dimension(**options).run_sql([(1, "A", 1.0, NOTED, "2024-01-01 10:00:00.5")])


def test_changed_validity_type_is_rejected(dimension):
    dim = dimension()
    dim.run_sql([row(1, "A", 1)])
    dim.options["validity_type"] = "date"
    with pytest.raises(Exception, match="Target has another type than date"):
        dim.run_sql([row(1, "A", 2)])


@pytest.mark.parametrize("validity_type", ["timestamp", "date"])
@pytest.mark.parametrize("source_type", list(SourceType))
@pytest.mark.parametrize("first", ["exclusive", "inclusive"])
def test_changed_validity_end_is_rejected(dimension, validity_type, source_type, first):
    dim = dimension(
        validity_type=validity_type, source_type=source_type, validity_end=first
    )
    dim.run_sql([row(1, "A", 1), row(2, "B", 1)])
    # A deletion says nothing about where the next version starts.
    dim.run_sql([row(2, "B", 4)])
    dim.run_sql([row(1, "A", 5), row(2, "C", 5)])
    batch = [row(1, "A", 6), row(2, "D", 6)]
    dim.options["validity_end"] = ({"exclusive", "inclusive"} - {first}).pop()
    with pytest.raises(Exception, match="do not end the way validity_end"):
        dim.run_sql(batch)
    dim.options["validity_end"] = first
    dim.run_sql(batch)


def test_date_target_accepts_default_options_for_whole_dates(dimension):
    dim = dimension(validity_type="date")
    dim.run_sql([row(1, "A", 1)])
    del dim.options["validity_type"]
    dim.run_sql([row(1, "B", 2)])
    with pytest.raises(Exception, match="target stores dates"):
        dim.run_sql([(1, "C", 1.0, NOTED, "2024-01-03 10:00:00")])


@pytest.mark.parametrize("latest_flag", [False, True])
def test_preview_shows_the_changes_without_writing(spark, dimension, latest_flag):
    dim = dimension(enable_latest_record_flag=latest_flag)
    dim.run_sql([row(1, "A", 1), row(2, "B", 1), row(3, "C", 1)])
    dim.run_sql([row(1, "A", 2), row(3, "C", 2)])
    before = spark.table(dim.actual).collect()

    # Key 1 changes, key 2 reappears, key 3 is deleted.
    batch = [row(1, "Z", 3), row(2, "B", 3)]
    preview = spark.sql(dim.script(batch).preview)
    expected = SCD2Loader(spark).transform(
        spark.createDataFrame(batch, SCHEMA),
        df_tgt=spark.table(dim.actual),
        **dim.options,
    )

    def rows(df):
        return sorted(map(repr, df.drop("insert_date").collect()))

    assert preview.columns == expected.columns
    assert rows(preview) == rows(expected)
    assert len(rows(preview)) == (5 if latest_flag else 4)
    assert spark.table(dim.actual).collect() == before


def test_load_can_continue_a_table_written_by_sql(spark, dimension):
    dim = dimension()
    dim.run_sql([row(1, "A", 1), row(2, "B", 1)])
    df = spark.createDataFrame([row(1, "A", 2), row(2, "C", 2)], SCHEMA)
    result = SCD2Loader(spark).load(df, dim.actual, **dim.options).table
    assert result.count() == 3


def test_script_lists_all_statements_in_order():
    script = generate_scd2_sql("s", "a.b", COLUMNS, "id")
    positions = [str(script).index(s) for s in script.statements]
    assert positions == sorted(positions)
    assert "CREATE TABLE IF NOT EXISTS `a`.`b`" in str(script)


@pytest.mark.parametrize(
    ("arguments", "error"),
    [
        ({"business_keys": []}, BusinessKeysEmptyError),
        ({"business_keys": "missing"}, DataValidationError),
        ({"columns": [*COLUMNS, "deleted"]}, DataValidationError),
        ({"columns": [*COLUMNS, "id"]}, ConfigurationError),
        ({"ignore_columns": ["missing"]}, DataValidationError),
        ({"source_table": "s; DROP TABLE x`"}, ConfigurationError),
    ],
)
def test_invalid_arguments(arguments, error):
    valid = {
        "source_table": "s",
        "target_table": "t",
        "columns": COLUMNS,
        "business_keys": "id",
    }
    with pytest.raises(error):
        generate_scd2_sql(**{**valid, **arguments})
