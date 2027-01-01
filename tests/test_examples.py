"""The notebooks in examples/ must run from top to bottom and pass their own checks."""

from __future__ import annotations

import re
from pathlib import Path
from types import SimpleNamespace
from uuid import uuid4

import pytest
from pyspark.errors import AnalysisException

EXAMPLES = Path(__file__).parent.parent / "examples"
RUN_ALL = EXAMPLES / "run_all.py"
NOTEBOOKS = sorted(path for path in EXAMPLES.glob("*/*.py"))


def name(path):
    """The name that run_all uses, such as scd2/daily_snapshots."""
    return path.relative_to(EXAMPLES).with_suffix("").as_posix()


def run(path, spark, parameters, run_notebook=None):
    """Run the Python cells of a notebook, with stand-ins for what Databricks adds."""
    widgets = {}
    dbutils = SimpleNamespace(
        library=SimpleNamespace(restartPython=lambda: None),
        notebook=SimpleNamespace(run=run_notebook),
        widgets=SimpleNamespace(
            text=lambda name, default: widgets.setdefault(
                name, parameters.get(name, default)
            ),
            get=widgets.__getitem__,
        ),
    )
    names = {
        "__name__": "__main__",
        "dbutils": dbutils,
        "display": lambda df: df.collect(),
        "spark": spark,
    }
    for number, cell in enumerate(path.read_text().split("# COMMAND ----------")):
        # Magic cells, such as %pip, are comments.
        exec(compile(cell, f"{name(path)}, cell {number}", "exec"), names)


@pytest.fixture(autouse=True)
def query_parameters(spark, monkeypatch):
    """Fill in dates as text where open source Delta 4 rejects parameters.

    Databricks accepts them, as its integration job tests with SQL files.
    """
    try:
        spark.sql("SELECT :a", args={"a": 1}).collect()
    except AnalysisException:
        original = type(spark).sql

        def sql(self, query, args=None, **options):
            for key, value in (args or {}).items():
                query = query.replace(f":{key}", f"DATE '{value}'")
            return original(self, query, **options)

        monkeypatch.setattr(type(spark), "sql", sql)


@pytest.fixture
def schema(spark):
    schema = f"spark_catalog.examples_{uuid4().hex}"
    yield schema
    spark.sql("USE spark_catalog.default")
    spark.sql(f"DROP SCHEMA IF EXISTS {schema} CASCADE")


@pytest.mark.parametrize("path", NOTEBOOKS, ids=name)
def test_notebook_passes_its_checks(path, spark, schema, tmp_path):
    parameters = {"schema": schema, "checkpoint_folder": str(tmp_path)}
    run(path, spark, parameters)
    tables = [row.tableName for row in spark.sql(f"SHOW TABLES IN {schema}").collect()]
    assert all(table.startswith("example_") for table in tables)


def test_notebook_can_run_again(spark, schema):
    for _ in range(2):
        run(EXAMPLES / "scd1/update_in_place.py", spark, {"schema": schema})


def test_run_all_has_every_notebook(spark, schema):
    started = []

    def run_notebook(path, timeout, arguments):
        started.append(path)
        assert arguments == {"schema": schema}

    run(RUN_ALL, spark, {"schema": schema}, run_notebook)
    assert sorted(started) == [f"./{name(path)}" for path in NOTEBOOKS]


def test_docs_list_every_notebook():
    page = (EXAMPLES.parent / "docs" / "examples.md").read_text()
    listed = re.findall(r"^\| `(\w+/\w+)`", page, flags=re.MULTILINE)
    assert sorted(listed) == [name(path) for path in NOTEBOOKS]


def test_run_all_reports_a_failed_notebook(spark, schema):
    def run_notebook(path, timeout, arguments):
        if path == "./append/events":
            raise RuntimeError("broken")

    with pytest.raises(AssertionError, match=r"failed:\nappend/events: broken$"):
        run(RUN_ALL, spark, {"schema": schema}, run_notebook)
