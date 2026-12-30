"""The query that generate_sql() makes of a function's steps must give the same rows."""

from __future__ import annotations

from datetime import date, datetime
from decimal import Decimal

import pyspark.sql.functions as f
import pytest
from pyspark.errors import AnalysisException
from pyspark.sql import Window

import loadx
from loadx.exceptions import ConfigurationError
from loadx.utils.pipeline import record, to_query

DAY = date(2024, 1, 2)


@pytest.fixture(scope="module", autouse=True)
def tables(spark):
    spark.sql("CREATE SCHEMA IF NOT EXISTS steps")
    people = [(1, " Ann ", "x"), (2, "Bob", None), (3, None, "y"), (3, None, "y")]
    orders = [
        (1, Decimal("900.50"), DAY, ["a", "b"]),
        (1, Decimal("200.00"), DAY, []),
        (2, None, date(2024, 1, 1), None),
        (9, Decimal("5.00"), date(2024, 2, 1), ["it's"]),
    ]
    for name, rows, schema in (
        ("people", people, "id int, name string, `the-city` string"),
        ("orders", orders, "id int, amount decimal(9,2), day date, tags array<string>"),
    ):
        df = spark.createDataFrame(rows, schema)
        df.write.format("delta").mode("overwrite").saveAsTable(f"steps.{name}")
    spark.sql("CREATE OR REPLACE VIEW steps.known AS SELECT id FROM steps.people")
    yield
    spark.sql("DROP SCHEMA steps CASCADE")


def people(spark):
    return spark.table("steps.people")


def orders(spark):
    return spark.table("steps.orders")


def spent(spark, day=DAY):
    return spark.sql(
        "SELECT id, sum(amount) AS spent FROM steps.orders "
        f"WHERE day <= DATE '{day}' GROUP BY id"
    )


def clean(df):
    return df.withColumn("name", f.trim("name"))


def add_tier(df, gold_from):
    is_gold = f.col("spent") >= gold_from
    return df.withColumn("tier", f.when(is_gold, "gold").otherwise("it's \\ 'low'"))


def sql_then_dataframe_steps(spark):
    return (
        people(spark)
        .join(spent(spark), "id", "left")
        .transform(clean)
        .transform(add_tier, gold_from=1000)
    )


def dataframe_steps_into_sql(spark):
    rows = people(spark).transform(clean)
    return spark.sql(
        "SELECT p.*, s.spent, '{{x}}' AS braces FROM {people} p JOIN {spent} s ON p.id = s.id",
        people=rows,
        spent=spent(spark),
    )


def temporary_view(spark):
    spent(spark).createOrReplaceTempView("Totals")
    return spark.sql("WITH big AS (SELECT * FROM totals) SELECT * FROM big -- :day")


def parameters(spark):
    return spark.sql(
        """SELECT :text AS a, ':text' AS b, :number AS c, :moment AS d, :price AS e,
        :ratio AS f, :empty AS g, :yes AS h, "1::int" AS i;""",
        args={
            "text": "it's \\ :number",
            "number": 5_000_000_000,
            "moment": datetime(2024, 1, 2, 3, 4, 5, 678),
            "price": Decimal("1.50"),
            "ratio": 0.1,
            "empty": None,
            "yes": True,
        },
    )


def positional_parameters(spark):
    return spark.sql("SELECT ? AS a, '?' AS b, ? AS c", args=["x", 2])


def windows(spark):
    by_id = Window.partitionBy("id").orderBy(f.col("amount").desc_nulls_last())
    running = by_id.rowsBetween(Window.unboundedPreceding, 0)
    return orders(spark).select(
        "id",
        f.row_number().over(by_id).alias("n"),
        f.sum("amount").over(running).alias("total"),
        f.lag("day", 1).over(by_id).alias("before"),
        (f.max("amount").over(Window.partitionBy("id")) + 1).alias("top"),
    )


def self_join(spark):
    rows = spent(spark)
    left, right = rows.alias("l"), rows.alias("r")
    joined = left.join(right, f.col("l.id") <= f.col("r.id"), "full")
    return joined.select("l.id", f.col("r.id").alias("other"), "r.spent")


def join_on_columns_of_frames(spark):
    a, b = people(spark), orders(spark)
    kept = a.join(b, (a.id == b.id) & b.amount.isNotNull(), "right")
    return kept.select(a.id, b.id.alias("b_id"), a["the-city"], b.day).filter(b.id > 0)


def semi_and_anti_joins(spark):
    a = people(spark).join(orders(spark), "id", "left_semi")
    return a.unionByName(people(spark).join(orders(spark), "id", "left_anti"))


def set_operations(spark):
    ids = people(spark).select("id")
    more = orders(spark).select("id")
    return ids.union(more).exceptAll(more.limit(0)).intersect(ids).union(ids.distinct())


def aggregates(spark):
    return (
        orders(spark)
        .groupBy("id", f.year("day").alias("year"))
        .agg(
            f.countDistinct("day").alias("days"),
            f.sum(f.when(f.col("amount") > 1, 1)).alias("many"),
            f.avg("amount").alias("mean"),
        )
        .filter("days >= 1")
    )


def total(spark):
    return orders(spark).agg(f.count("*").alias("n"), f.max("day").alias("last"))


def explode(spark):
    rows = orders(spark).select("id", f.explode_outer("tags").alias("tag"))
    return rows.withColumn("id", f.col("id") + 1)


def sorted_limit(spark):
    return orders(spark).orderBy(f.desc("amount"), "id").limit(2).select("id")


def duplicates(spark):
    return (
        people(spark).dropDuplicates(["id"]).unionByName(people(spark).dropDuplicates())
    )


def renamed_and_dropped(spark):
    rows = people(spark).withColumnRenamed("the-city", "City").drop("name")
    return (
        rows.withColumn("id", f.col("id").cast("string"))
        .fillna("none")
        .where(f.col("City").isin("x", "none") | f.col("id").eqNullSafe(None))
    )


def views(spark):
    return spark.table("steps.known").repartition(2)


def nested(spark):
    rows = orders(spark).select(
        f.struct("id", f.col("day").alias("d")).alias("s"), "tags"
    )
    return rows.select("s.d", f.get("tags", f.lit(0)).alias("first"), "s")


def transform_without_change(spark):
    return people(spark).transform(lambda df: df)


def require_parameters(spark):
    """Open source Delta 4.5 breaks them on Spark 4.3, also without loadx."""
    try:
        spark.sql("SELECT :a", args={"a": 1})
    except AnalysisException:
        pytest.skip("This Spark session does not support query parameters")


PIPELINES = [
    sql_then_dataframe_steps,
    dataframe_steps_into_sql,
    temporary_view,
    parameters,
    positional_parameters,
    windows,
    self_join,
    join_on_columns_of_frames,
    semi_and_anti_joins,
    set_operations,
    aggregates,
    total,
    explode,
    sorted_limit,
    duplicates,
    renamed_and_dropped,
    views,
    nested,
    transform_without_change,
]


@pytest.mark.parametrize("pipeline", PIPELINES)
def test_query_gives_the_same_rows(spark, pipeline):
    if pipeline in (parameters, positional_parameters):
        require_parameters(spark)
    with record(spark) as recording:
        rows = pipeline(spark)
    query = to_query(rows, recording)
    spark.catalog.dropTempView("totals")
    actual = spark.sql(query)
    assert actual.schema.simpleString() == rows.schema.simpleString()
    assert sorted(map(repr, actual.collect())) == sorted(map(repr, rows.collect()))


def test_steps_keep_their_names_and_text(spark):
    with record(spark) as recording:
        rows = sql_then_dataframe_steps(spark)
    query = to_query(rows, recording)
    names = ["spent_step AS", "clean_step AS", "add_tier_step AS"]
    positions = [query.index(name) for name in names]
    assert positions == sorted(positions)
    assert "WHERE day <= DATE '2024-01-02' GROUP BY id" in query


def test_recording_ends_with_the_block(spark):
    before = type(spark).sql
    with pytest.raises(ZeroDivisionError), record(spark):
        _ = 1 / 0
    assert type(spark).sql is before


def python_udf(spark):
    return people(spark).withColumn("name", f.udf(lambda v: v)("name"))


def random_numbers(spark):
    return people(spark).withColumn("r", f.rand())


def python_rows(spark):
    return spark.createDataFrame([(1,)], "id int")


def older_version(spark):
    return spark.read.option("versionAsOf", 0).table("steps.people")


def constant_order(spark):
    return people(spark).orderBy(f.lit("x"))


def lambda_function(spark):
    return orders(spark).select(f.transform("tags", lambda t: f.upper(t)).alias("t"))


def view_from_elsewhere(spark):
    return spark.sql("SELECT * FROM from_elsewhere")


def table_from_elsewhere(spark):
    return spark.table("from_elsewhere")


def repeated_columns(spark):
    return people(spark).select("id", "id")


@pytest.mark.parametrize(
    ("pipeline", "message"),
    [
        (python_udf, "cannot turn the function"),
        (random_numbers, "cannot turn the function"),
        (python_rows, "cannot turn"),
        (older_version, "older table version"),
        (constant_order, "sorting by a constant"),
        (lambda_function, "cannot turn the function"),
        (view_from_elsewhere, "created outside"),
        (table_from_elsewhere, "created outside"),
        (repeated_columns, "repeated columns"),
    ],
)
def test_steps_without_sql_are_rejected(spark, pipeline, message):
    spark.range(1).createOrReplaceTempView("from_elsewhere")
    with record(spark) as recording:
        rows = pipeline(spark)
    with pytest.raises(ConfigurationError, match=message):
        to_query(rows, recording)


def test_script_of_a_whole_pipeline_matches_load(spark, table):
    def declare(name):
        @loadx.table(name=name, primary_key="id", write_strategy="scd2")
        def dim(day):
            rows = people(spark).distinct().join(spent(spark, day), "id", "left")
            return rows.transform(add_tier, 1000).withColumn(
                "snapshot_date", f.lit(day)
            )

        return dim

    expected, actual = declare(table), declare(f"{table}_sql")
    try:
        for day in (date(2024, 1, 1), DAY):
            summary = expected.load(day)
            script = actual.generate_sql(day)
            for statement in script.statements:
                spark.sql(statement).collect()
            assert spark.sql(script.preview).isEmpty()
            rows, wanted = (
                sorted(map(repr, df.drop("insert_date").collect()))
                for df in (spark.table(actual.name), summary.table)
            )
            assert rows == wanted
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {actual.name}")
