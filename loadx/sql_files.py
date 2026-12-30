"""Run a flow of SQL files, where each file makes a view that later files read.

The views are not created. Each file becomes a named step of one query, so tables cannot
read each other's views, and parameters and `generate_sql()` work.
"""

from __future__ import annotations

import os
import re
from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING, Any, NoReturn

from pyspark.errors import PySparkException

from loadx.exceptions import ConfigurationError
from loadx.utils.delta import quote_identifier

if TYPE_CHECKING:
    from collections.abc import Iterator, Sequence

    from pyspark.sql import DataFrame, SparkSession

_TOKEN = re.compile(
    r"""(?P<space>\s+|--[^\n]*)|(?P<comment>/\*)"""
    r"""|[rR]'[^']*'|[rR]"[^"]*"|'(?:[^'\\]|\\.)*'|"(?:[^"\\]|\\.)*"|`(?:[^`]|``)*`"""
    r"""|\w+|(?P<unclosed>['"`])|.""",
    re.DOTALL,
)
_COMMENT_EDGE = re.compile(r"/\*|\*/")
_QUERIES = {"SELECT", "WITH", "FROM", "VALUES", "TABLE"}
_HEADERS = {
    ("CREATE", *replace, temporary, "VIEW")
    for replace in ((), ("OR", "REPLACE"))
    for temporary in ("TEMP", "TEMPORARY")
}
_FORM = "CREATE OR REPLACE TEMP VIEW name AS SELECT ..."


@dataclass(frozen=True)
class _Token:
    text: str
    start: int
    end: int

    @property
    def word(self) -> str:
        return self.text.upper()


@dataclass(frozen=True)
class _Step:
    """The query of one file. `view` is None for a plain query."""

    path: Path
    view: str | None
    query: str
    first_line: int


def run_sql_files(
    spark: SparkSession,
    files: Sequence[str | os.PathLike[str]],
    args: dict[str, Any] | None = None,
) -> DataFrame:
    """Run SQL files in order and return the rows of the last one.

    Each file holds one `CREATE [OR REPLACE] TEMP VIEW name AS` query, which can read the
    views of the files before it. The last file can also be a plain query. The files are
    joined into one query, so no view is created in the Spark session.

    Args:
        spark: The Spark session.
        files: Paths of the files, in the order they build on each other. Pass the first
            few to see the rows of an earlier step.
        args: Values for the parameters in the files, such as `:run_date`. Every file
            can use them.

    Returns:
        The rows of the last file, for example to return from a `loadx.table` function

    Raises:
        ConfigurationError: When there are no files, or a file is not one such statement

    Example:
        ```python
        @loadx.table(
            name="gold.dim_customer",
            primary_key="customer_id",
            write_strategy="scd2",
        )
        def dim_customer(run_date):
            return loadx.run_sql_files(
                spark,
                ["sql/01_orders.sql", "sql/02_customer.sql"],
                args={"run_date": run_date},
            )
        ```
    """
    if isinstance(files, (str, os.PathLike)):
        raise ConfigurationError("files must be a list of paths, not one path")
    steps = [_read(Path(file)) for file in files]
    if not steps:
        raise ConfigurationError("files must have at least one path")
    _validate_views(steps)
    query, first_lines = _join(steps)
    try:
        return spark.sql(query, args=args)
    except PySparkException as error:
        _add_place(error, steps, first_lines)
        raise


def _read(path: Path) -> _Step:
    # Editors on Windows can start a file with a byte order mark.
    text = path.read_text(encoding="utf-8-sig")
    tokens = _one_statement(path, list(_tokens(path, text)))
    view = None
    if tokens[0].word == "CREATE":
        view, tokens = _split_header(path, tokens)
    first = next((t.word for t in tokens if t.text != "("), "")
    if first not in _QUERIES:
        _fail(
            path,
            f"has {first or 'no query'} where a query should start. Only queries can "
            "run here, and loadx writes the table",
        )
    _validate_parentheses(path, tokens)
    start = tokens[0].start
    # Up to the last token, which leaves out a comment that would hide what follows.
    query = text[start : tokens[-1].end]
    return _Step(path, view, query, first_line=text.count("\n", 0, start) + 1)


def _tokens(path: Path, text: str) -> Iterator[_Token]:
    """The parts of the SQL text, without spaces and comments."""
    position = 0
    while match := _TOKEN.match(text, position):
        position = match.end()
        if match["comment"]:
            position = _comment_end(path, text, position)
        elif match["unclosed"]:
            _fail(path, f"has a {match[0]} that is not closed")
        elif not match["space"]:
            yield _Token(match[0], match.start(), match.end())


def _comment_end(path: Path, text: str, position: int) -> int:
    """Where the comment ends. Spark allows comments inside comments."""
    depth = 1
    while depth:
        edge = _COMMENT_EDGE.search(text, position)
        if edge is None:
            _fail(path, "has a comment that is not closed")
        depth += 1 if edge[0] == "/*" else -1
        position = edge.end()
    return position


def _one_statement(path: Path, tokens: list[_Token]) -> list[_Token]:
    while tokens and tokens[-1].text == ";":
        tokens = tokens[:-1]
    if not tokens:
        _fail(path, "is empty")
    if any(token.text == ";" for token in tokens):
        _fail(path, "has more than one statement. Put each view in its own file")
    return tokens


def _split_header(path: Path, tokens: list[_Token]) -> tuple[str, list[_Token]]:
    """The name of the view, and the tokens of its query."""
    words = [token.word for token in tokens]
    size = next((len(h) for h in _HEADERS if tuple(words[: len(h)]) == h), None)
    if size is None or words[size + 1 : size + 2] != ["AS"]:
        _fail(path, f"must start with {_FORM}, without columns or other options")
    name = tokens[size].text
    if name.startswith("`"):
        name = name[1:-1].replace("``", "`")
    query = tokens[size + 2 :]
    if not query:
        _fail(path, "has no query after AS")
    return name, query


def _validate_parentheses(path: Path, tokens: list[_Token]) -> None:
    """One too many would end the step early, and hide which file is wrong."""
    depth = 0
    for token in tokens:
        depth += {"(": 1, ")": -1}.get(token.text, 0)
        if depth < 0:
            break
    if depth:
        _fail(path, "has parentheses that do not match")


def _validate_views(steps: list[_Step]) -> None:
    files: dict[str, Path] = {}
    for step in steps[:-1]:
        if step.view is None:
            _fail(
                step.path, f"must start with {_FORM}. Only the last file can do without"
            )
    for step in steps:
        if step.view is None:
            continue
        other = files.setdefault(step.view.lower(), step.path)
        if other is not step.path:
            _fail(
                step.path,
                f"creates the view {step.view!r} again, after {other}. "
                "Give each one its own name",
            )


def _join(steps: list[_Step]) -> tuple[str, list[int]]:
    """One query with every step, and the line where the query of each step starts."""
    query, first_lines = "", []
    for step in steps:
        if step.view is None:
            query += "\nSELECT * FROM (\n"
        else:
            query += f"{',' if query else 'WITH'}\n{quote_identifier(step.view)} AS (\n"
        first_lines.append(query.count("\n") + 1)
        query += f"{step.query}\n)"
    last = steps[-1].view
    if last is not None:
        query += f"\nSELECT * FROM {quote_identifier(last)}"
    return query, first_lines


def _add_place(
    error: PySparkException, steps: list[_Step], first_lines: list[int]
) -> None:
    """Say which file Spark's line number is in."""
    found = re.search(r"\bline (\d+)", str(error))
    if found is None:
        return
    line = int(found[1])
    for step, first in zip(steps, first_lines, strict=True):
        if first <= line <= first + step.query.count("\n"):
            place = step.first_line + line - first
            error.add_note(
                f"loadx: line {line} of the query is line {place} of {step.path}"
            )


def _fail(path: Path, problem: str) -> NoReturn:
    raise ConfigurationError(f"{path} {problem}")
