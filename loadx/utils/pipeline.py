"""Turn the steps that build a DataFrame into one SQL query.

The function of a table is run while its `spark.sql()` calls, temporary views and
`DataFrame.transform()` calls are recorded. SQL steps keep their own text, and the
DataFrame operations between them are converted by `plan_sql`. Nothing is written.
"""

from __future__ import annotations

import re
import sys
from contextlib import contextmanager
from copy import copy
from dataclasses import dataclass, field
from datetime import UTC, date, datetime
from decimal import Decimal
from string import Formatter
from typing import TYPE_CHECKING, Any

from loadx.exceptions import ConfigurationError
from loadx.utils.delta import quote_identifier as q
from loadx.utils.plan_sql import (
    PlanConverter,
    Query,
    output,
    unique_names,
    unsupported,
)
from loadx.utils.sql import string

if TYPE_CHECKING:
    from collections.abc import Callable, Iterator

    from pyspark.sql import DataFrame, SparkSession

# Strings, quoted names and comments are matched first, so that nothing in them changes.
_TOKENS = re.compile(
    r"""'(?:[^'\\]|\\.)*'|"(?:[^"\\]|\\.)*"|`[^`]*`|--[^\n]*|/\*.*?\*/"""
    r"""|::|(?<![\w)\]`]):(?P<name>[A-Za-z_]\w*)|(?P<position>\?)|(?P<word>[A-Za-z_]\w*)""",
    re.DOTALL,
)


# SHOW and DESCRIBE only read, for example to find the newest partition.
_QUERIES = {"SELECT", "WITH", "FROM", "VALUES", "TABLE", "SHOW", "DESCRIBE", "DESC"}
_WRITES = re.compile(
    r"\b(?:INSERT\s+(?:INTO|OVERWRITE)|MERGE\s+(?:WITH\s+SCHEMA\s+EVOLUTION\s+)?INTO"
    r"|DELETE\s+FROM|UPDATE\s+.+?\s+SET)\b",
    re.IGNORECASE | re.DOTALL,
)


@dataclass
class Step:
    """A DataFrame made by one step. `text` is set for `spark.sql()` steps."""

    name: str
    rows: DataFrame
    text: str | None = None
    args: Any = None
    frames: dict[str, Any] = field(default_factory=dict)
    views: dict[str, DataFrame] = field(default_factory=dict)
    settings: Any = None


@dataclass
class Recording:
    steps: list[Step] = field(default_factory=list)
    views: dict[str, DataFrame] = field(default_factory=dict)


@contextmanager
def record(spark: SparkSession) -> Iterator[Recording]:
    """Record the steps that run in this block."""
    recording = Recording()
    frame = type(spark.range(0))

    def sql(original: Callable[..., DataFrame]) -> Callable[..., DataFrame]:
        def run(
            self: SparkSession,
            sqlQuery: str,  # noqa: N803 -- PySpark's name
            *a: Any,
            **kw: Any,
        ) -> DataFrame:
            _require_query(sqlQuery)
            views = dict(recording.views)
            rows = original(self, sqlQuery, *a, **kw)
            # Copied, because the function may change them for its next query.
            args = copy(kw.get("args", a[0] if a else None))
            frames = {k: v for k, v in kw.items() if k != "args"}
            step = Step(_caller(), rows, sqlQuery, args, frames, views, _settings(self))
            recording.steps.append(step)
            return rows

        return run

    def transform(original: Callable[..., DataFrame]) -> Callable[..., DataFrame]:
        def run(self: DataFrame, func: Any, *a: Any, **kw: Any) -> DataFrame:
            rows = original(self, func, *a, **kw)
            name = getattr(func, "__name__", "step")
            recording.steps.append(Step(name, rows))
            return rows

        return run

    def view(original: Callable[..., None]) -> Callable[..., None]:
        def run(self: DataFrame, name: str) -> None:
            original(self, name)
            recording.views[name.lower()] = self

        return run

    patches: list[tuple[type, str, Callable[[Any], Any]]] = [
        (type(spark), "sql", sql),
        (frame, "transform", transform),
        (frame, "createOrReplaceTempView", view),
        (frame, "createTempView", view),
    ]
    undo: list[tuple[type, str, Any]] = []
    try:
        for cls, name, wrap in patches:
            owner = next(c for c in cls.__mro__ if name in c.__dict__)
            original = owner.__dict__[name]
            undo.append((owner, name, original))
            setattr(owner, name, wrap(original))
        yield recording
    finally:
        for owner, name, original in reversed(undo):
            setattr(owner, name, original)


def _require_query(text: str) -> None:
    """Stop before a command runs, as generating SQL must not change anything."""
    start = re.sub(r"^(?:\s|\(|--[^\n]*(?:\n|$)|/\*.*?\*/)+", "", text, flags=re.DOTALL)
    first = re.match(r"\w*", start)
    word = first[0].upper() if first else ""
    # A write can also follow WITH or FROM. Strings and comments do not count.
    code = _TOKENS.sub(lambda m: m[0] if m["word"] else " ", text)
    write = _WRITES.search(code)
    if write:
        word = write[0].split()[0].upper()
    if write or word not in _QUERIES:
        raise ConfigurationError(
            f"generate_sql() found the command {word} in the table's function. Only "
            "queries can be part of the script, so run it outside the function"
        )


def _settings(spark: Any) -> Any:
    """What the meaning of a query depends on, such as the schema and time zone."""
    if not hasattr(spark, "_jsparkSession"):
        # Spark Connect only reads a query when it is used, with the last settings.
        return None
    state = spark._jsparkSession.sessionState()
    manager = state.catalogManager()
    place = (manager.currentCatalog().name(), *manager.currentNamespace())
    return state.conf().getAllConfs(), place


def _caller() -> str:
    """Name of the user's function that called spark.sql()."""
    frame = sys._getframe(1)
    while frame.f_back is not None:
        module = frame.f_globals.get("__name__", "")
        if not module.startswith(("pyspark", "loadx.")):
            break
        frame = frame.f_back
    return frame.f_code.co_name


def to_query(rows: DataFrame, recording: Recording) -> str:
    """The SQL query that gives the same rows."""
    if not hasattr(rows, "_jdf"):
        raise ConfigurationError(
            "generate_sql() needs a classic Spark session. It does not work with Spark "
            "Connect, which Databricks serverless and shared compute use"
        )
    spark = rows.sparkSession
    if spark.conf.get("spark.sql.caseSensitive") == "true":
        raise ConfigurationError("generate_sql() needs spark.sql.caseSensitive=false")
    settings = _settings(spark)
    if any(s.text and s.settings != settings for s in recording.steps):
        raise ConfigurationError(
            "The table's function changes Spark settings or the current schema "
            "between its steps, which a script cannot do. Set them before calling generate_sql()"
        )
    query = _QueryBuilder(spark, recording).build(rows)
    # Spark checks the text, and a difference here means that a step was misread.
    parsed = spark.sql(query)
    if parsed.dtypes != rows.dtypes:
        raise ConfigurationError(
            "generate_sql() could not reproduce the columns of this table's function: "
            f"{rows.dtypes} became {parsed.dtypes}"
        )
    return query


class _QueryBuilder:
    def __init__(self, spark: SparkSession, recording: Recording) -> None:
        self.recording = recording
        self.converter = PlanConverter(spark, self._known)
        self.ctes: list[str] = []
        self.done: dict[int, Query] = {}
        # Any word in the user's SQL may be a table that a step's name would hide.
        self.names = {
            word.lower()
            for step in recording.steps
            for word in re.findall(r"\w+", step.text or "")
        }
        self.temporary = {
            row["viewName"].lower()
            for row in spark.sql("SHOW VIEWS").collect()
            if row["isTemporary"]
        }

    def build(self, rows: DataFrame) -> str:
        last = self._frame(rows)
        select = f"SELECT {', '.join(q(c) for c in rows.columns)}\nFROM {last.source}"
        if len({c.lower() for c in rows.columns}) < len(rows.columns):
            raise ConfigurationError(
                f"The table's function returns repeated columns: {rows.columns}"
            )
        if not self.ctes:
            return select
        return "WITH " + ",\n".join(self.ctes) + f"\n{select}"

    def _frame(self, rows: DataFrame) -> Query:
        return self.converter.convert(_plan(rows))

    def _known(self, node: Any) -> Query | None:
        """The CTE of the step that made this plan."""
        for index, step in enumerate(self.recording.steps):
            plan = _plan(step.rows)
            # Joining a DataFrame with itself gives one side new column ids.
            if plan.equals(node) or (
                step.text is not None
                and node.resolved()
                and plan.sameResult(node)
                # sameResult() ignores names, and the columns are matched by position.
                and [n for _, n in output(plan)] == [n for _, n in output(node)]
            ):
                if index not in self.done:
                    if step.text is None and self._is_pending(index):
                        continue
                    self.done[index] = self._add(index, step)
                found = self.done[index]
                ids = [key for key, _ in output(node)]
                names = [name for _, name in found.columns]
                return found._replace(columns=list(zip(ids, names, strict=True)))
        return None

    def _is_pending(self, index: int) -> bool:
        """A transform is converted from its own plan, which must not find itself."""
        return index in self._converting

    _converting: tuple[int, ...] = ()

    def _add(self, index: int, step: Step) -> Query:
        columns = output(_plan(step.rows))
        if step.text is None:
            self._converting = (*self._converting, index)
            query = self.converter.convert(_plan(step.rows))
            self._converting = self._converting[:-1]
            if query.is_name:  # The step returned its input unchanged.
                return query
            text, columns = query.text, query.columns
        else:
            text = self._text(step)
        unique = unique_names(columns)
        names = ""
        if step.text is not None and unique != columns:
            names = f" ({', '.join(q(name) for _, name in unique)})"
        name = self._name(step.name)
        self.ctes.append(f"{name}{names} AS (\n{text}\n)")
        return Query(name, unique, is_name=True)

    def _name(self, function: str) -> str:
        """A name that is unlikely to hide a table that a step reads."""
        base = re.sub(r"\W", "", function)
        base = "" if base in ("", "module", "lambda", "step") else f"{base}_"
        name = f"{base}step"
        number = 2
        while name.lower() in self.names:
            name = f"{base}step_{number}"
            number += 1
        self.names.add(name.lower())
        return name

    def _text(self, step: Step) -> str:
        """The user's own SQL, with its parameters and DataFrames filled in."""
        text = (step.text or "").strip().rstrip(";").rstrip()
        if step.frames:
            text = self._format(text, step.frames)
        views: dict[str, DataFrame] = {}
        positions = iter(step.args if isinstance(step.args, (list, tuple)) else ())
        named = step.args if isinstance(step.args, dict) else {}

        def replace(match: re.Match[str]) -> str:
            name, word = match["name"], match["word"]
            if name is not None and name in named:
                return literal(named[name])
            if match["position"] and step.args:
                return literal(next(positions))
            quoted = match[0][1:-1] if match[0].startswith("`") else None
            view = (word or quoted or "").lower()
            if view in views or not self._reads(step, view):
                return match[0]
            if view in step.views:
                views[view] = step.views[view]
            else:
                raise ConfigurationError(
                    f"generate_sql() found the temporary view {view!r}, which was "
                    "created outside the table's function. Create it in a step"
                )
            return match[0]

        text = _TOKENS.sub(replace, text)
        if not views:
            return text
        # The same names as the views, so the user's text stays as it is.
        ctes = []
        for name, rows in views.items():
            found = self._frame(rows)
            select = f"SELECT * FROM {found.source}"  # noqa: S608 -- all identifiers are quoted
            ctes.append(f"{q(name)} AS ({select})")
        return "WITH " + ",\n".join(ctes) + f"\nSELECT * FROM (\n{text}\n)"

    def _reads(self, step: Step, view: str) -> bool:
        """Whether the word is a temporary view, not a table or column of that name."""
        if view not in step.views and view not in self.temporary:
            return False
        plan = _plan(step.rows).toString().lower()
        return f"view (`{view}`" in plan

    def _format(self, text: str, frames: dict[str, Any]) -> str:
        builder = self

        class Frames(Formatter):
            def get_field(self, name: str, args: Any, kwargs: Any) -> Any:
                if name not in kwargs:
                    raise unsupported(f"{{{name}}} in spark.sql()")
                return kwargs[name], name

            def format_field(self, value: Any, spec: str) -> str:
                if hasattr(value, "sparkSession"):
                    return builder._frame(value).source
                # As PySpark fills them in, which keeps other values as plain text.
                return format(string(value) if isinstance(value, str) else value, spec)

        return Frames().vformat(text, (), frames)


def _plan(rows: DataFrame) -> Any:
    return rows._jdf.queryExecution().analyzed()


def literal(value: Any) -> str:
    """The SQL literal with the same value and type as a query parameter."""
    if value is None:
        return "NULL"
    if isinstance(value, bool):
        return str(value).lower()
    if isinstance(value, int):
        # A minus sign could otherwise join another one and start a comment.
        return f"({value})" if value < 0 else str(value)
    if isinstance(value, float):
        return f"double({string(str(value))})"
    if isinstance(value, Decimal) and value.is_finite():
        return f"({value:f}BD)" if value.is_signed() else f"{value:f}BD"
    if isinstance(value, str):
        return string(value)
    if isinstance(value, datetime):
        # Spark reads one without a time zone in Python's own.
        return f"TIMESTAMP_LTZ {string(value.astimezone(UTC).isoformat(' '))}"
    if isinstance(value, date):
        return f"DATE {string(value.isoformat())}"
    raise unsupported(f"a query parameter of type {type(value).__name__}")
