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
    spark.sql("CREATE OR REPLACE TABLE base_step USING delta AS SELECT 99 AS id")
    yield
    spark.sql("DROP SCHEMA steps CASCADE")
    spark.sql("DROP TABLE base_step")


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


def temporary_view_as_table(spark):
    spent(spark).withColumn("more", f.col("spent") + 1).createOrReplaceTempView(
        "totals"
    )
    return spark.table("totals").select("totals.id", "more")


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
    joined = a.join(b, (a.id == b.id) & b.amount.isNotNull(), "right")
    kept = joined.filter(b.id > 0).orderBy(b.id)
    return kept.select(a.id, b.id.alias("b_id"), a["the-city"], b.day)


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


def swapped_names(spark):
    spark.sql("SELECT 1 AS a, 2 AS b")
    return spark.sql("SELECT 1 AS b, 2 AS a")


def nested_casts(spark):
    rows = spark.sql("SELECT named_struct('a', 1, 'b', 2) AS s, array('01') AS k")
    return rows.selectExpr(
        "CAST(s AS STRUCT<b:INT,a:INT>).a AS v", "CAST(k AS ARRAY<INT>) AS k"
    )


def ignored_nulls(spark):
    by_day = Window.orderBy("day", f.desc("id"))
    amount = "amount"
    return orders(spark).select(
        f.first(amount, ignorenulls=True).over(by_day).alias("first"),
        f.last(amount, True).over(by_day).alias("last"),
        f.last(amount).over(by_day).alias("plain"),
        f.nth_value(amount, 1, True).over(by_day).alias("nth"),
        f.expr("lag(amount) IGNORE NULLS OVER (ORDER BY day, id DESC)").alias("lag"),
        f.lead(amount, 1, 0).over(by_day).alias("lead"),
    )


def ignored_nulls_in_groups(spark):
    return orders(spark).groupBy("id").agg(f.max("day"), f.first("amount", True))


def name_like_a_generated_one(spark):
    rows = spark.sql("SELECT 1 AS id, 2 AS id, 3 AS id_2")
    rows.createOrReplaceTempView("totals")
    return spark.sql("SELECT id_2 FROM totals")


def table_named_like_a_step(spark):
    def base():
        return spark.sql("SELECT 1 AS id")

    return spark.sql("SELECT * FROM {x} UNION ALL SELECT * FROM base_step", x=base())


def dropped_view(spark):
    spark.sql("SELECT 1 AS id").createOrReplaceTempView("base_step")
    spark.catalog.dropTempView("base_step")
    return spark.sql("SELECT id FROM base_step")


def formatted_values(spark):
    return spark.sql(
        "SELECT '{n:03d}' AS code, 1 - {minus} AS more, {text} AS text",
        n=7,
        minus=-1,
        text="it's",
    )


def negative_parameter(spark):
    return spark.sql(
        "SELECT id FROM VALUES (1), (2) AS t(id) WHERE id > 0-:n", args={"n": -1}
    )


def changed_arguments(spark):
    values = {"x": 1}
    rows = spark.sql("SELECT :x AS v", args=values)
    values["x"] = 2
    return rows


def common_functions(spark):
    """Functions whose SQL Spark writes from their arguments, and other usual ones."""
    joined = people(spark).join(orders(spark).withColumnRenamed("id", "key"))
    return joined.select(
        f.expr("nvl(name, 'none')").alias("nvl"),
        f.expr("nvl2(name, amount, 0)").alias("nvl2"),
        f.expr("nullif(id, key)").alias("nullif"),
        f.expr("date_part('month', day)").alias("part"),
        f.to_date(f.lit("02/01/2024"), "dd/MM/yyyy").alias("parsed"),
        f.to_timestamp(f.col("day").cast("string"), "yyyy-MM-dd").alias("moment"),
        f.expr("try_cast(name AS INT)").alias("cast"),
        f.date_format("day", "yyyy-MM").alias("month"),
        f.date_trunc("month", "day").alias("start"),
        f.date_add("day", 3).alias("later"),
        f.months_between("day", f.lit("2023-01-01")).alias("months"),
        f.concat_ws("-", "id", "name").alias("joined"),
        f.regexp_replace("name", r"\s+", " ").alias("replaced"),
        f.regexp_extract("name", r"(\w)", 1).alias("letter"),
        f.split("name", "n").alias("split"),
        f.try_element_at("tags", f.lit(-1)).alias("tag"),
        f.size("tags").alias("size"),
        f.lit(1.5).alias("constant"),
        f.round(f.col("amount") / 3, 2).alias("third"),
        f.greatest("id", "key").alias("most"),
        f.sha2("name", 256).alias("hash"),
        f.lpad(f.col("id").cast("string"), 5, "0").alias("padded"),
        f.col("name").like("%n%").alias("like"),
        f.col("name").rlike("^B").alias("rlike"),
        f.col("name").substr(1, 2).alias("part_of_name"),
        f.initcap(f.lower("name")).alias("cased"),
        f.array("id", "key").alias("ids"),
        f.coalesce("the-city", f.lit("?")).alias("city"),
        f.lit(None).cast("date").alias("nothing"),
        (f.col("amount") * 2).cast("double").alias("double"),
        f.col("day").between("2024-01-01", "2024-01-31").alias("january"),
    )


def outdated_arguments(spark):
    """In a self join, one side of nvl() keeps the ids of the other."""
    rows = people(spark).selectExpr("id", "nvl(name, 'none') AS name")
    other = rows.selectExpr("id AS other_id", "nvl(name, 'x') AS other")
    return rows.join(other, f.col("id") == f.col("other_id"))


def text_after_a_join(spark):
    """Text in expr() names columns that both sides have."""
    left, right = people(spark).alias("l"), orders(spark).alias("r")
    joined = left.join(right, f.expr("l.id = r.id AND r.amount > 0"), "left")
    kept = joined.filter("r.id > 0 OR l.name = 'l.id'")
    return kept.selectExpr("r.id AS `Key`", "l.id + 1 AS next", "upper(name)", "day")


def joins_on_names(spark):
    a, b = people(spark), orders(spark).withColumnRenamed("day", "name")
    parts = [a.join(b, ["id"], how).drop(b["name"]) for how in ("right", "outer")]
    return parts[0].unionByName(parts[1]).select("ID", "amount", "the-city")


def stars(spark):
    a, b = people(spark).alias("a"), orders(spark).alias("b")
    joined = a.join(b, f.col("a.id") == f.col("b.id"))
    return joined.select("a.*", f.col("b.amount")).select("*", f.lit(1).alias("one"))


def cleaned(spark):
    rows = orders(spark).withColumn("ratio", f.expr("CAST('NaN' AS DOUBLE)"))
    filled = rows.fillna(0).fillna({"amount": 1, "id": "7"}).dropna(subset=["day"])
    more = rows.na.drop(thresh=4, subset=["id", "amount", "day", "ratio"])
    return filled.unionByName(more).toDF("a", "b", "c", "d", "e").drop("d", "nothing")


def missing_columns(spark):
    ids = people(spark).select("id", "name")
    totals = spent(spark).withColumnRenamed("id", "ID")
    return ids.unionByName(totals, allowMissingColumns=True)


def text_beside_operators(spark):
    either = f.expr("id = 1 OR id = 3 -- one of two")
    rows = people(spark).filter(either & f.col("name").isNull())
    others = people(spark).filter(~f.expr("id = 1 OR id = 3"))
    more = f.expr("id + 1") * 2
    return rows.union(others).select(more.alias("a"), f.expr("id + 1 AS b"))


def decimal_constants(spark):
    big, small = Decimal("12345678901.25"), Decimal("200.50")
    rows = orders(spark).filter(f.col("amount") >= small)
    return rows.select("amount", f.lit(big).cast("string"), f.lit(Decimal("0.05")))


def table_read_after_a_step_like_it(spark):
    def base():
        return spark.sql("SELECT 1 AS id")

    return base().union(spark.table("base_step"))


def struct_fields_from_text(spark):
    left = spark.sql("SELECT 1 AS a").alias("l")
    joined = left.join(spark.sql("SELECT 2 AS a").alias("r"))
    fields = f.struct(f.expr("r.a"), f.expr("l.a + 1 AS z"))
    return joined.select(fields.alias("s"), f.lit(Decimal("1E+12")).cast("string"))


def total_of_text(spark):
    return orders(spark).groupBy().agg(f.sum(f.expr("id + 1")).alias("v"))


def replaced_columns(spark):
    rows = people(spark).withColumns(
        {"ID": f.col("id") * 10, "name": f.concat("name", f.col("id").cast("string"))}
    )
    return rows.withColumn("n", f.expr("try_cast(name AS INT)")).filter(
        ~f.col("n").isNull() | (rows.ID > 10)
    )


def used_twice(spark):
    rows = people(spark).transform(clean)
    kept = rows.filter("id > 1").select("*")
    return rows.join(kept.select("id"), "id", "left_anti").union(kept)


PIPELINES = [
    text_after_a_join,
    joins_on_names,
    stars,
    text_beside_operators,
    decimal_constants,
    struct_fields_from_text,
    total_of_text,
    table_read_after_a_step_like_it,
    cleaned,
    missing_columns,
    replaced_columns,
    used_twice,
    swapped_names,
    nested_casts,
    ignored_nulls,
    ignored_nulls_in_groups,
    name_like_a_generated_one,
    table_named_like_a_step,
    dropped_view,
    formatted_values,
    negative_parameter,
    changed_arguments,
    common_functions,
    outdated_arguments,
    sql_then_dataframe_steps,
    dataframe_steps_into_sql,
    temporary_view,
    temporary_view_as_table,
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


NEEDS_CONNECT_4 = (
    dataframe_steps_into_sql,
    table_named_like_a_step,
    formatted_values,
    parameters,
)
WITH_PARAMETERS = (
    parameters,
    positional_parameters,
    negative_parameter,
    changed_arguments,
)


@pytest.mark.parametrize("pipeline", PIPELINES)
def test_query_gives_the_same_rows(spark, pipeline):
    if is_connect(spark) and spark.version < "4" and pipeline in NEEDS_CONNECT_4:
        pytest.skip("spark.sql() takes no DataFrames there, and no exact decimals")
    if pipeline in WITH_PARAMETERS:
        require_parameters(spark)
    with record(spark) as recording:
        rows = pipeline(spark)
    query = to_query(rows, recording)
    schema, expected = rows.schema, rows.collect()
    # Spark Connect reads a view when it is used, so it is dropped after that.
    spark.catalog.dropTempView("totals")
    actual = spark.sql(query)
    assert actual.schema.simpleString() == schema.simpleString()
    assert sorted(map(repr, actual.collect())) == sorted(map(repr, expected))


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


def lambda_beside_a_column_like_it(spark):
    """A repeated column x is called x_2 in SQL, like variables of a lambda."""
    left = spark.sql("SELECT 1 AS x, array(1, 2) AS xs").alias("l")
    joined = left.join(spark.sql("SELECT 10 AS x").alias("r"))
    several = [f.transform("xs", lambda x: x + f.col("r.x")) for _ in range(4)]
    return joined.select(*(c.alias(f"v{i}") for i, c in enumerate(several)))


def sorted_window(spark):
    text = "SELECT *, max(day) OVER (PARTITION BY id ORDER BY (day)) AS m FROM steps.orders"
    return spark.sql(text).dropDuplicates(["id", "m", "day", "amount"])


def options_left_out(spark):
    options = {"ignoreNullFields": "false"}
    return people(spark).select(f.to_json(f.struct("id"), options).alias("v"))


def constant_total(spark):
    return people(spark).groupBy().agg(f.lit(1).alias("v"))


def limit_in_partitions(spark):
    return people(spark).sortWithinPartitions("id").limit(1)


def sorted_duplicates(spark):
    newest = orders(spark).orderBy(f.desc("day")).filter("id > 0")
    return newest.dropDuplicates(["id"])


def sorted_duplicates_further_down(spark):
    newest = spark.sql("SELECT * FROM steps.orders ORDER BY day DESC")
    renamed = newest.limit(3).withColumnRenamed("tags", "t").fillna(0)
    return renamed.dropDuplicates(["id"])


def sorted_text_with_brackets(spark):
    text = "SELECT * FROM steps.orders ORDER BY coalesce(amount, id) DESC"
    return spark.sql(text).dropDuplicates(["id"])


def sorted_view(spark):
    orders(spark).orderBy("day").createOrReplaceTempView("totals")
    return spark.table("totals").dropDuplicates(["id"])


def table_in_text(spark):
    spark.sql("SELECT 1 AS id").createOrReplaceTempView("totals")
    return people(spark).filter(
        "id IN (TABLE totals) OR id IN (SELECT (id) FROM totals)"
    )


def named_constant_total(spark):
    return people(spark).groupBy().agg(f.expr("1 AS id"))


def changed_schema_of_a_view(spark):
    try:
        spark.catalog.setCurrentDatabase("steps")
        spark.sql("SELECT id FROM people").createOrReplaceTempView("totals")
    finally:
        spark.catalog.setCurrentDatabase("default")
    return spark.sql("SELECT * FROM totals")


def subquery_in_text(spark):
    spark.sql("SELECT 1 AS id").createOrReplaceTempView("totals")
    return people(spark).filter("id IN (SELECT id FROM totals)")


def constant_total_in_text(spark):
    return people(spark).groupBy().agg(f.expr("1").alias("v"))


def changed_schema(spark):
    try:
        spark.catalog.setCurrentDatabase("steps")
        return spark.sql("SELECT id FROM people")
    finally:
        spark.catalog.setCurrentDatabase("default")


def changed_settings(spark):
    zone = spark.conf.get("spark.sql.session.timeZone")
    try:
        spark.conf.set("spark.sql.session.timeZone", "Asia/Tokyo")
        return spark.sql("SELECT CAST(TIMESTAMP '2024-01-01 20:00:00Z' AS DATE) AS d")
    finally:
        spark.conf.set("spark.sql.session.timeZone", zone)


def replaced_view(spark):
    spark.sql("SELECT 1 AS id").createOrReplaceTempView("totals")
    rows = spark.sql("SELECT * FROM totals")
    spark.sql("SELECT 2 AS id").createOrReplaceTempView("totals")
    return rows


def repeated_columns(spark):
    return people(spark).select("id", "id")


ONLY_CLASSIC_REJECTS = (
    lambda_function,
    options_left_out,
    changed_schema,
    changed_settings,
)


def is_connect(spark):
    return not hasattr(spark, "_jsparkSession")


def test_case_sensitive_names_are_rejected(spark):
    spark.conf.set("spark.sql.caseSensitive", "true")
    try:
        with record(spark) as recording:
            rows = spent(spark)
        with pytest.raises(ConfigurationError, match="caseSensitive=false"):
            to_query(rows, recording)
    finally:
        spark.conf.unset("spark.sql.caseSensitive")


def test_works_where_case_sensitivity_cannot_be_read(spark, monkeypatch):
    """As on Databricks serverless, which refuses to read most settings."""
    read = type(spark.conf).get

    def get(self, key, *default):
        if key == "spark.sql.caseSensitive":
            raise AnalysisException(f"[CONFIG_NOT_AVAILABLE] {key}")
        return read(self, key, *default)

    with monkeypatch.context() as patch:
        patch.setattr(type(spark.conf), "get", get)
        with record(spark) as recording:
            rows = temporary_view(spark).transform(add_tier, gold_from=1000)
        query = to_query(rows, recording)
    expected = rows.collect()
    spark.catalog.dropTempView("totals")
    assert sorted(map(repr, spark.sql(query).collect())) == sorted(map(repr, expected))


def test_sort_of_a_window_is_allowed(spark):
    test_query_gives_the_same_rows(spark, sorted_window)


def test_replaced_view(spark):
    """Classic Spark reads the first view here, and Spark Connect the last one."""
    if not is_connect(spark):
        test_query_gives_the_same_rows(spark, replaced_view)
        return
    with record(spark) as recording:
        rows = replaced_view(spark)
    with pytest.raises(ConfigurationError, match="created twice"):
        to_query(rows, recording)


@pytest.mark.parametrize(
    "pipeline", [lambda_function, lambda_beside_a_column_like_it, options_left_out]
)
def test_connect_keeps_lambdas_and_options(spark, pipeline):
    if not is_connect(spark):
        pytest.skip("Classic Spark leaves these out of its SQL")
    test_query_gives_the_same_rows(spark, pipeline)


@pytest.mark.parametrize(
    ("pipeline", "message"),
    [
        (python_udf, "cannot turn"),
        (random_numbers, "cannot turn the function"),
        (python_rows, "cannot turn"),
        (older_version, "older table version|read with options"),
        (constant_order, "sorting by a constant"),
        (lambda_function, "cannot turn the function"),
        (view_from_elsewhere, "created outside"),
        (table_from_elsewhere, "created outside"),
        (options_left_out, "cannot turn the expression"),
        (constant_total, "without an aggregate"),
        (limit_in_partitions, "depends on partitions"),
        (sorted_duplicates, "depends on partitions"),
        (sorted_duplicates_further_down, "depends on partitions"),
        (changed_schema_of_a_view, "current schema"),
        (subquery_in_text, "cannot turn"),
        (table_in_text, "cannot turn"),
        (sorted_text_with_brackets, "depends on partitions"),
        (sorted_view, "depends on partitions"),
        (named_constant_total, "without an aggregate"),
        (constant_total_in_text, "without an aggregate"),
        (changed_schema, "current schema"),
        (changed_settings, "changes Spark settings"),
        (repeated_columns, "repeated columns"),
    ],
)
def test_steps_without_sql_are_rejected(spark, pipeline, message):
    if is_connect(spark) and pipeline in ONLY_CLASSIC_REJECTS:
        pytest.skip("Spark Connect keeps these steps as they were written")
    spark.range(1).createOrReplaceTempView("from_elsewhere")
    with record(spark) as recording:
        rows = pipeline(spark)
    with pytest.raises(ConfigurationError, match=message):
        to_query(rows, recording)


@pytest.mark.parametrize(
    "text",
    [
        "-- Add a row\n INSERT INTO steps.people VALUES (7, 'x', 'y')",
        "WITH q AS (SELECT 7, 'x', 'y') INSERT /* */ INTO steps.people SELECT * FROM q",
        "FROM steps.people INSERT INTO steps.people SELECT 7, 'x', 'y'",
    ],
)
def test_commands_do_not_run(spark, text):
    with record(spark), pytest.raises(ConfigurationError, match="command INSERT"):
        spark.sql(text)
    assert people(spark).filter("id = 7").isEmpty()


def test_words_of_commands_in_text_are_allowed(spark):
    with record(spark):
        rows = spark.sql("SELECT 'INSERT INTO x' AS `delete from` -- merge into y")
    assert rows.count() == 1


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
