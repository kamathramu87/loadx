"""run_sql_files() must give the same rows as creating the views one by one."""

from __future__ import annotations

from datetime import date
from uuid import uuid4

import pytest
from pyspark.errors import AnalysisException, PySparkException

import loadx
from loadx.exceptions import ConfigurationError

DAY_1, DAY_2 = date(2024, 1, 1), date(2024, 1, 2)
PAID = """\
-- Orders; paid only /* AS
CREATE OR REPLACE TEMP VIEW paid AS
SELECT /*+ COALESCE(1) */ id, amount FROM flow.orders
WHERE day <= DATE '{day}' AND note <> 'a;b -- c'; -- end;
"""
SPENT = """\
/* outer /* inner */ still a comment */
create temporary view `Spent So Far` as
WITH big AS (SELECT * FROM PAID)
SELECT id, sum(amount) AS spent FROM big GROUP BY id
-- no semicolon"""
TIERS = """\
CREATE OR REPLACE TEMP VIEW tiers AS
SELECT id, IF(spent >= 100, 'gold', r'a\\') AS tier, DATE '{day}' AS snapshot_date
FROM `spent so far`
"""


@pytest.fixture(scope="module", autouse=True)
def orders(spark):
    spark.sql("CREATE SCHEMA IF NOT EXISTS flow")
    spark.sql(
        "CREATE OR REPLACE TABLE flow.orders USING delta AS SELECT * FROM VALUES "
        "(1, 60, DATE '2024-01-01', 'x'), (1, 60, DATE '2024-01-02', 'x'), "
        "(2, 5, DATE '2024-01-01', 'x'), (3, 9, DATE '2024-01-01', 'a;b -- c') "
        "AS t(id, amount, day, note)"
    )
    # Left behind by another table, and must not be read.
    spark.sql("CREATE OR REPLACE TEMP VIEW paid AS SELECT 99 AS id, 1 AS amount")
    yield
    spark.sql("DROP VIEW paid")
    spark.sql("DROP SCHEMA flow CASCADE")


@pytest.fixture
def write(tmp_path):
    """Write SQL texts to numbered files and return their paths."""

    def run(*texts):
        paths = []
        for number, text in enumerate(texts, start=1):
            path = tmp_path / f"{uuid4().hex}_{number}.sql"
            path.write_text(text, encoding="utf-8")
            paths.append(path)
        return paths

    return run


def flow(write, day):
    return write(*(text.replace("{day}", str(day)) for text in (PAID, SPENT, TIERS)))


def rows(df):
    return sorted(map(tuple, df.collect()))


def test_reads_views_of_earlier_files(spark, write):
    first = loadx.run_sql_files(spark, flow(write, DAY_1))
    second = loadx.run_sql_files(spark, flow(write, DAY_2))

    # Read after both are made, as they use the same names.
    assert rows(first) == [(1, "a\\", DAY_1), (2, "a\\", DAY_1)]
    assert rows(second) == [(1, "gold", DAY_2), (2, "a\\", DAY_2)]


def test_creates_no_views(spark, write):
    loadx.run_sql_files(spark, flow(write, DAY_1)).collect()

    assert not spark.catalog.tableExists("tiers")
    assert rows(spark.table("paid")) == [(99, 1)]


def test_first_files_show_an_earlier_step(spark, write):
    files = flow(write, DAY_2)

    assert rows(loadx.run_sql_files(spark, files[:1])) == [(1, 60), (1, 60), (2, 5)]
    assert rows(loadx.run_sql_files(spark, files[:2])) == [(1, 120), (2, 5)]


@pytest.mark.parametrize(
    "last",
    [
        "SELECT x + 1 AS x FROM one",
        "WITH two AS (SELECT x + 1 AS x FROM one) SELECT * FROM two; -- end",
        "(SELECT 2 AS x) INTERSECT (SELECT x + 1 FROM one)",
        "\ufeffVALUES (2)",
    ],
)
def test_last_file_can_be_a_plain_query(spark, write, last):
    files = write("CREATE TEMP VIEW one AS SELECT 1 AS x", last)

    assert rows(loadx.run_sql_files(spark, [str(file) for file in files])) == [(2,)]


def test_plain_files_are_read_by_their_name(spark, tmp_path):
    texts = {
        "01_Paid.sql": "-- the stale view must not win\nSELECT 7 AS id, 2 AS amount;",
        "2-doubled.sql": "SELECT id, amount * 2 AS amount FROM paid",
        "03_named.sql": "CREATE TEMP VIEW other AS SELECT * FROM doubled",
        "04_last-step.sql": "SELECT id, amount FROM other",
    }
    for name, text in texts.items():
        (tmp_path / name).write_text(text, encoding="utf-8")

    files = [tmp_path / name for name in texts]

    assert rows(loadx.run_sql_files(spark, files)) == [(7, 4)]
    assert rows(loadx.run_sql_files(spark, files[:2])) == [(7, 4)]


@pytest.mark.parametrize("name", ["01.sql", "02_.sql", "my-step.sql", "a b.sql"])
def test_plain_file_needs_a_usable_name(spark, tmp_path, write, name):
    (tmp_path / name).write_text("SELECT 1 AS x", encoding="utf-8")

    with pytest.raises(ConfigurationError, match="needs a name that later files"):
        loadx.run_sql_files(spark, [tmp_path / name, *write("SELECT 1")])


def test_plain_files_cannot_share_a_name(spark, tmp_path):
    files = [tmp_path / name for name in ("1_a.sql", "2_A.sql", "3_a.sql")]
    for file in files:
        file.write_text("SELECT 1 AS x", encoding="utf-8")

    # The last file is not read by name, so its own name does not matter.
    assert rows(loadx.run_sql_files(spark, files[::2])) == [(1,)]
    with pytest.raises(ConfigurationError, match="Give each file its own name"):
        loadx.run_sql_files(spark, files)


def test_view_can_have_the_name_of_the_table_it_reads(spark, write):
    spark.sql("CREATE OR REPLACE TABLE flow_people USING delta AS SELECT 1 AS id")
    try:
        files = write(
            "CREATE OR REPLACE TEMP VIEW flow_people AS SELECT id + 1 AS id FROM flow_people",
            "SELECT id FROM flow_people",
        )
        assert rows(loadx.run_sql_files(spark, files)) == [(2,)]
    finally:
        spark.sql("DROP TABLE flow_people")


def test_parameters_in_every_file(spark, write):
    try:
        spark.sql("SELECT :a", args={"a": 1}).collect()
    except AnalysisException:
        pytest.skip("This Spark session does not support query parameters")
    files = write(
        "CREATE TEMP VIEW late AS SELECT id FROM flow.orders WHERE day >= :day",
        "SELECT id, :day AS day FROM late",
    )

    result = loadx.run_sql_files(spark, files, args={"day": DAY_2})

    assert rows(result) == [(1, DAY_2)]


@pytest.mark.parametrize("strategy", ["scd2", "scd1", "overwrite", "append"])
def test_load_and_generated_sql_write_the_same_table(spark, table, write, strategy):
    def declare(name):
        options = {"primary_key": "id"} if strategy.startswith("scd") else {}

        @loadx.table(name=name, write_strategy=strategy, **options)
        def tiers(day):
            return loadx.run_sql_files(spark, flow(write, day))

        return tiers

    expected, actual = declare(table), declare(f"{table}_sql")
    try:
        for day in (DAY_1, DAY_2):
            expected.load(day)
            for statement in actual.generate_sql(day).statements:
                spark.sql(statement).collect()
        tables = [spark.table(t.name).drop("insert_date") for t in (expected, actual)]
        assert rows(tables[0].select("id", "tier"))[0] == (
            (1, "gold") if strategy in ("scd1", "overwrite") else (1, "a\\")
        )
        assert sorted(map(str, tables[0].collect())) == sorted(
            map(str, tables[1].collect())
        )
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {actual.name}")


@pytest.mark.parametrize(
    ("text", "message"),
    [
        ("", "is empty"),
        ("-- nothing\n;", "is empty"),
        ("CREATE TEMP VIEW a AS SELECT 1; SELECT 2", "more than one statement"),
        ("SET x = 1", "has SET where a query should start"),
        ("INSERT INTO t SELECT 1", "has INSERT where a query should start"),
        ("CREATE TEMP VIEW a AS INSERT INTO t SELECT 1", "has INSERT where"),
        ("CREATE TEMP VIEW a AS", "no query after AS"),
        ("CREATE TEMP VIEW a AS (", "has no query where"),
        ("CREATE TABLE a AS SELECT 1", "must start with CREATE OR REPLACE TEMP VIEW"),
        ("CREATE VIEW a AS SELECT 1", "must start with"),
        ("CREATE GLOBAL TEMP VIEW a AS SELECT 1", "must start with"),
        ("CREATE TEMP VIEW a (x) AS SELECT 1", "without columns or other options"),
        ("CREATE TEMP VIEW", "must start with"),
        ("SELECT 'a", "has a ' that is not closed"),
        ("SELECT 1 /* a /* b */", "comment that is not closed"),
        ("SELECT 1) UNION (SELECT 2", "parentheses that do not match"),
        ("SELECT (1", "parentheses that do not match"),
    ],
)
def test_rejects_other_statements(spark, write, text, message):
    (file,) = write(text)

    with pytest.raises(ConfigurationError) as error:
        loadx.run_sql_files(spark, [file])

    assert message in str(error.value)
    assert file.name in str(error.value)


def test_rejects_wrong_lists_of_files(spark, write):
    view = "CREATE TEMP VIEW {} AS SELECT 1 AS x"

    with pytest.raises(ConfigurationError, match="at least one"):
        loadx.run_sql_files(spark, [])
    with pytest.raises(ConfigurationError, match="not one path"):
        loadx.run_sql_files(spark, "sql/a.sql")
    with pytest.raises(ConfigurationError, match="has the name 'A', which"):
        loadx.run_sql_files(spark, write(view.format("a"), view.format("A")))
    with pytest.raises(FileNotFoundError):
        loadx.run_sql_files(spark, ["missing.sql"])


def test_spark_error_names_the_file(spark, write):
    files = write(
        "CREATE TEMP VIEW a AS\nSELECT 1 AS x",
        "-- comment\nCREATE TEMP VIEW b AS\nSELECT x,\n  wrong_column\nFROM a",
        "SELECT * FROM b",
    )

    with pytest.raises(PySparkException, match="wrong_column") as error:
        loadx.run_sql_files(spark, files).collect()

    (note,) = error.value.__notes__
    assert note.endswith(f"is line 4 of {files[1]}")
