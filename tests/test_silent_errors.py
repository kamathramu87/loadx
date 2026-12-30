"""Input that used to change or lose data without an error."""

from __future__ import annotations

import pytest

from loadx import CDCLoader, SCD1Loader, SCD2Loader, SourceType, generate_scd2_sql
from loadx.exceptions import ConfigurationError, DataValidationError


def run_sql(spark, df, table, **options):
    """Load with the generated script instead of load()."""
    view = f"{table}_source"
    df.createOrReplaceTempView(view)
    try:
        for statement in generate_scd2_sql(
            view, table, df.columns, "id", **options
        ).statements:
            spark.sql(statement).collect()
    finally:
        spark.catalog.dropTempView(view)


def load_scd2(spark, df, table, use_sql=False, **options):
    if use_sql:
        run_sql(spark, df, table, **options)
    else:
        SCD2Loader(spark).load(df, table, "id", **options)


def dated(spark, day, value, key="1"):
    return spark.sql(
        f"SELECT {key} AS id, {value} AS value, '2024-01-{day:02d}' AS snapshot_date"
    )


def snapshot(spark, day, rows):
    return spark.createDataFrame(
        [(key, city, f"2024-01-{day:02d}") for key, city in rows],
        "id int, city string, snapshot_date string",
    )


def state(spark, table, column="value"):
    df = spark.table(table).orderBy("id", "valid_from")
    return [(r["id"], r[column], r["active_flag"]) for r in df.collect()]


ADA = "named_struct('first', 'Ada', 'last', 'Lovelace')"
ADA_SWAPPED = "named_struct('last', 'Lovelace', 'first', 'Ada')"


@pytest.mark.parametrize("wrap", ["{}", "array({})", "named_struct('person', {})"])
def test_struct_fields_are_matched_by_name(spark, table, wrap):
    load_scd2(spark, dated(spark, 1, wrap.format(ADA)), table)
    before = state(spark, table)
    load_scd2(spark, dated(spark, 2, wrap.format(ADA_SWAPPED)), table)
    assert state(spark, table) == before
    changed = wrap.format(ADA_SWAPPED.replace("Ada", "Eve"))
    load_scd2(spark, dated(spark, 3, changed), table)
    old, new = state(spark, table)
    assert old == (*before[0][:2], False)
    assert "first='Eve', last='Lovelace'" in repr(new[1])


def test_struct_fields_are_matched_by_name_in_other_loaders(spark, table):
    loader = SCD1Loader(spark)
    loader.load(dated(spark, 1, ADA), table, "id")
    result = loader.load(dated(spark, 1, ADA_SWAPPED), table, "id").table
    assert result.first().value.first == "Ada"
    history = f"{table}_history"
    try:
        for day, value in ((1, ADA), (2, ADA_SWAPPED)):
            feed = dated(spark, day, value).selectExpr("*", "'u' AS op")
            CDCLoader(spark).load_scd2(feed, history, "id", "snapshot_date")
        assert [r[1].first for r in state(spark, history)] == ["Ada"]
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {history}")


def test_null_struct_stays_null(spark, table):
    load_scd2(spark, dated(spark, 1, ADA), table)
    load_scd2(spark, dated(spark, 2, f"if(false, {ADA_SWAPPED}, null)"), table)
    assert state(spark, table)[1] == (1, None, True)


def test_script_rejects_structs_in_another_order(spark, table):
    load_scd2(spark, dated(spark, 1, ADA), table, use_sql=True)
    with pytest.raises(Exception, match="loadx: Source columns have other types"):
        load_scd2(spark, dated(spark, 2, ADA_SWAPPED), table, use_sql=True)
    assert len(state(spark, table)) == 1


@pytest.mark.parametrize("use_sql", [False, True])
@pytest.mark.parametrize("value", ["10.7D", "10.7BD"])
def test_fractions_in_an_integer_column_are_rejected(spark, table, use_sql, value):
    load_scd2(spark, dated(spark, 1, "10"), table, use_sql)
    with pytest.raises(Exception, match=r"10\.7|other types"):
        load_scd2(spark, dated(spark, 2, value), table, use_sql)
    assert state(spark, table) == [(1, 10, True)]


@pytest.mark.parametrize(
    ("stored", "sent"),
    [
        ("10", "10L"),
        ("10", "10.0D"),
        ("10", "'10'"),
        ("10L", "10"),
        ("'10'", "10"),
        ("CAST(0.3 AS DECIMAL(10, 2))", "0.1D + 0.2D"),
        ("CAST(0.1 AS FLOAT)", "0.1D"),
        ("DATE'2024-01-01'", "'2024-01-01'"),
        ("DATE'2024-01-01'", "TIMESTAMP'2024-01-01 00:00:00'"),
        ("array(1)", "array(1L)"),
        ("1.5D", "1.5BD"),
        ("DATE'2024-01-01'", "'2024-01-01T00:00:00'"),
        ("CAST(NULL AS INT)", "NULL"),
    ],
)
def test_equal_values_of_another_type_start_no_version(spark, table, stored, sent):
    load_scd2(spark, dated(spark, 1, stored), table)
    before = state(spark, table)
    load_scd2(spark, dated(spark, 2, sent), table)
    load_scd2(spark, dated(spark, 3, sent), table)
    assert state(spark, table) == before


@pytest.mark.parametrize(
    ("stored", "sent", "message"),
    [
        ("10", "'abc'", "'abc'"),
        ("10", "'007'", "'007'"),
        ("10", "3000000000L", "3000000000"),
        ("array(1)", "array(2, 10.7D)", r"10\.7"),
        ("DATE'2024-01-01'", "TIMESTAMP'2024-01-01 10:30:00'", "10:30"),
        ("DATE'2024-01-01'", "'2024-01-01 10:30:00'", "10:30"),
        ("DATE'2024-01-01'", "'not-a-date'", "not-a-date"),
        ("CAST(1 AS FLOAT)", "2147483647", "2147483647"),
        ("1D", "9007199254740993L", "9007199254740993"),
        ("CAST(1 AS DECIMAL(4, 2))", "12345", "12345"),
        ("10", "array(10)", "types do not match"),
        ("DATE'2024-01-01'", "5", "types do not match"),
        (ADA, "named_struct('first', 'Ada')", "types do not match"),
    ],
)
def test_values_that_do_not_fit_are_rejected(spark, table, stored, sent, message):
    load_scd2(spark, dated(spark, 1, stored), table)
    before = state(spark, table)
    with pytest.raises(DataValidationError, match=message):
        load_scd2(spark, dated(spark, 2, sent), table)
    assert state(spark, table) == before


def test_text_keys_are_not_merged_with_other_numbers(spark, table):
    loader = SCD1Loader(spark)
    loader.load(dated(spark, 1, "'a'", key="123"), table, "id")
    with pytest.raises(DataValidationError, match="00123"):
        loader.load(dated(spark, 1, "'b'", key="'00123'"), table, "id")


def test_rounded_keys_are_rejected(spark, table):
    load_scd2(spark, dated(spark, 1, "'a'", key="CAST(1.2 AS DECIMAL(4, 1))"), table)
    for key in ("1.21D", "'1.21'"):
        with pytest.raises(DataValidationError, match=r"1\.21"):
            load_scd2(spark, dated(spark, 2, "'b'", key=key), table)
    load_scd2(spark, dated(spark, 2, "'a'", key="'1.20'"), table)
    assert len(state(spark, table)) == 1


def test_script_checks_types_of_an_empty_table(spark, table):
    load_scd2(spark, dated(spark, 1, "10"), table, use_sql=True)
    spark.sql(f"DELETE FROM {table}").collect()
    with pytest.raises(Exception, match="other types"):
        load_scd2(spark, dated(spark, 2, "10.7D"), table, use_sql=True)
    assert spark.table(table).isEmpty()


def test_script_accepts_wider_numbers_and_rejects_text_keys(spark, table):
    load_scd2(spark, dated(spark, 1, "1.50BD", key="123"), table, use_sql=True)
    before = state(spark, table)
    wider = "CAST(1.5 AS DECIMAL(12, 2))"
    for day in (1, 2):
        load_scd2(spark, dated(spark, day, wider, key="123L"), table, use_sql=True)
    with pytest.raises(Exception, match="other types"):
        load_scd2(spark, dated(spark, 3, "2.50BD", key="'00123'"), table, use_sql=True)
    assert state(spark, table) == before


def test_cdc_sequences_keep_their_order(spark, table):
    loader = CDCLoader(spark)

    def load(rows, seq):
        feed = spark.createDataFrame(rows, f"op string, id int, v string, seq {seq}")
        return loader.load_scd1(feed, table, "id", "seq").table.first().v

    load([("c", 1, "a", 8)], "int")
    assert load([("u", 1, "b", "9"), ("u", 1, "c", "10")], "string") == "c"
    spark.sql(f"DROP TABLE {table}")
    load([("c", 1, "a", "9")], "string")
    with pytest.raises(DataValidationError, match="sorts differently"):
        load([("u", 1, "b", 10)], "int")


def test_cdc_scd1_rejects_fractions_but_not_in_deletes(spark, table):
    loader = CDCLoader(spark)

    def load(op, day, value):
        feed = dated(spark, day, value).selectExpr("*", f"'{op}' AS op")
        return loader.load_scd1(feed, table, "id", "snapshot_date").table

    load("c", 1, "10")
    with pytest.raises(DataValidationError, match=r"10\.7"):
        load("u", 2, "10.7D")
    # Only the last change is written, so the one before it may hold anything.
    feed = dated(spark, 2, "10.7D").union(dated(spark, 3, "20D"))
    feed = feed.selectExpr("*", "'u' AS op")
    result = loader.load_scd1(feed, table, "id", "snapshot_date").table
    assert result.first().value == 20
    assert load("d", 4, "10.7D").isEmpty()


@pytest.mark.parametrize("use_sql", [False, True])
@pytest.mark.parametrize(
    "corrected",
    [
        [(1, "Berlin"), (2, "Rome")],
        [(1, "Bonn"), (2, "Paris")],
        [(1, "Berlin")],
        [(1, "Berlin"), (2, "Paris"), (3, "Oslo")],
    ],
)
def test_changed_snapshot_for_a_loaded_date_is_rejected(
    spark, table, use_sql, corrected
):
    load_scd2(spark, snapshot(spark, 1, [(1, "London"), (2, "Paris")]), table, use_sql)
    day5 = snapshot(spark, 5, [(1, "Berlin"), (2, "Paris")])
    load_scd2(spark, day5, table, use_sql)
    load_scd2(spark, day5, table, use_sql)  # the same rows are fine
    before = state(spark, table, "city")
    with pytest.raises(Exception, match="already loaded"):
        load_scd2(spark, snapshot(spark, 5, corrected), table, use_sql)
    assert state(spark, table, "city") == before
    load_scd2(spark, snapshot(spark, 6, corrected), table, use_sql)
    current = [r[:2] for r in state(spark, table, "city") if r[2]]
    assert current == corrected


@pytest.mark.parametrize("use_sql", [False, True])
def test_partial_snapshots_for_a_loaded_date(spark, table, use_sql):
    options = {"source_type": SourceType.INCREMENTAL}

    def load(rows):
        load_scd2(spark, snapshot(spark, 1, rows), table, use_sql, **options)

    load([(1, "A"), (2, "B")])
    load([(2, "B")])
    with pytest.raises(Exception, match="already loaded"):
        load([(3, "C")])


@pytest.mark.parametrize("use_sql", [False, True])
def test_backlog_repeating_a_loaded_date_is_accepted(spark, table, use_sql):
    """Key 2 was deleted after the repeated date, so it is no longer active."""
    day1 = snapshot(spark, 1, [(1, "A"), (2, "B")])
    day2 = snapshot(spark, 2, [(1, "C"), (2, "B")])
    day3 = snapshot(spark, 3, [(1, "C")])
    for df in (day1, day2, day3):
        load_scd2(spark, df, table, use_sql)
    before = state(spark, table, "city")
    load_scd2(spark, day1.union(day2).union(day3), table, use_sql)
    assert state(spark, table, "city") == before
    # Without rows for day 2, nothing can differ from it.
    load_scd2(spark, day1.union(snapshot(spark, 4, [(1, "C")])), table, use_sql)
    assert state(spark, table, "city") == before


def test_source_column_named_like_the_rank_is_kept(spark, table):
    df = spark.createDataFrame(
        [(1, 7, "2024-01-01"), (1, 8, "2024-01-02")],
        "id int, _LOADX_rank int, day string",
    )
    result = SCD1Loader(spark).load(df, table, "id", date_column="day").table
    assert [tuple(r) for r in result.collect()] == [(1, 8, "2024-01-02")]


def test_reserved_names_are_rejected(spark, table):
    feed = spark.sql("SELECT 'c' AS op, 1 AS id, 2 AS _loadx_is_delete, 3 AS seq")
    with pytest.raises(DataValidationError, match="reserved"):
        CDCLoader(spark).load_scd1(feed, table, "id", "seq")
    with pytest.raises(DataValidationError, match="reserved"):
        generate_scd2_sql("a", "b", ["id", "loadx_is_change", "snapshot_date"], "id")


def test_max_delete_fraction(spark, table):
    def load(day, keys, limit=0.5):
        df = snapshot(spark, day, [(k, "A") for k in keys])
        load_scd2(spark, df, table, max_delete_fraction=limit)

    load(1, range(4))
    load(2, range(2))
    before = state(spark, table, "city")
    with pytest.raises(DataValidationError, match="lacks 2 of the 2 keys"):
        load(3, [9])
    with pytest.raises(DataValidationError, match="lacks 1 of the 2 keys"):
        load(3, [0], limit=0)
    assert state(spark, table, "city") == before
    load(3, [9], limit=1)
    load(4, range(100))
    load(5, range(71), limit=0.29)  # 100 * 0.29 is less than 29 as a float
    load(6, [9], limit=1)
    assert [r[0] for r in state(spark, table, "city") if r[2]] == [9]


def test_max_delete_fraction_checks_every_snapshot(spark, table):
    """An incomplete snapshot between complete ones is found too."""
    parts = [
        snapshot(spark, d, [(k, "A") for k in ks])
        for d, ks in ((1, range(4)), (2, [0]), (3, range(4)))
    ]
    archive = parts[0].union(parts[1]).union(parts[2])
    with pytest.raises(DataValidationError, match="lacks 3 of the 4 keys"):
        load_scd2(spark, archive, table, max_delete_fraction=0.5)
    assert not spark.catalog.tableExists(table)


@pytest.mark.parametrize(
    "options",
    [
        {"max_delete_fraction": 1.5},
        {"max_delete_fraction": -0.1},
        {"max_delete_fraction": 0.1, "source_type": SourceType.INCREMENTAL},
    ],
)
def test_invalid_max_delete_fraction(spark, table, options):
    with pytest.raises(ConfigurationError, match="max_delete_fraction"):
        load_scd2(spark, snapshot(spark, 1, [(1, "A")]), table, **options)


def test_restoring_the_table_allows_older_snapshots(spark, table):
    """The recovery steps in docs/load/scd2.md."""
    load_scd2(spark, snapshot(spark, 1, [(1, "A"), (2, "B")]), table)
    version = spark.sql(f"DESCRIBE HISTORY {table}").first().version
    load_scd2(spark, snapshot(spark, 10, [(1, "wrong")]), table)
    spark.sql(f"RESTORE TABLE {table} TO VERSION AS OF {version}").collect()
    load_scd2(spark, snapshot(spark, 5, [(1, "C"), (2, "B")]), table)
    assert state(spark, table, "city") == [
        (1, "A", False),
        (1, "C", True),
        (2, "B", True),
    ]


@pytest.mark.parametrize("use_sql", [False, True])
@pytest.mark.parametrize("validity_type", ["timestamp", "date"])
@pytest.mark.parametrize("validity_end", ["exclusive", "inclusive"])
def test_changed_snapshot_with_validity_options(
    spark, table, use_sql, validity_type, validity_end
):
    options = {"validity_type": validity_type, "validity_end": validity_end}

    def load(day, rows):
        load_scd2(spark, snapshot(spark, day, rows), table, use_sql, **options)

    day5 = [(1, "Berlin"), (2, "Paris")]
    load(1, [(1, "London"), (2, "Paris"), (3, "Oslo")])
    load(5, day5)
    before = state(spark, table, "city")
    load(5, day5)
    assert state(spark, table, "city") == before
    with pytest.raises(Exception, match="already loaded"):
        load(5, [(1, "Berlin"), (2, "Rome")])
    with pytest.raises(Exception, match="already loaded"):
        load(5, [*day5, (3, "Oslo")])
    assert state(spark, table, "city") == before


def test_max_delete_fraction_with_validity_options(spark, table):
    options = {
        "validity_type": "date",
        "validity_end": "inclusive",
        "max_delete_fraction": 0.5,
    }
    load_scd2(spark, snapshot(spark, 1, [(1, "A"), (2, "B")]), table, **options)
    with pytest.raises(DataValidationError, match="lacks 2 of the 2 keys"):
        load_scd2(spark, snapshot(spark, 2, [(3, "C")]), table, **options)
    load_scd2(spark, snapshot(spark, 2, [(1, "A")]), table, **options)
    assert [r[0] for r in state(spark, table, "city") if r[2]] == [1]
