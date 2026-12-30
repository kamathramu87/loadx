"""Convert the analysed plan of a DataFrame back to SQL.

Works on classic Spark, whose plan is reachable from Python. Each supported operation
becomes one SELECT. Anything else raises an error rather than a guess.
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Any, NamedTuple

from loadx.exceptions import ConfigurationError
from loadx.utils.delta import quote_identifier as q

if TYPE_CHECKING:
    from collections.abc import Callable

# Their SQL text cannot be run, or would give other values in every run.
_UNSUPPORTED_EXPRESSIONS = (
    "UDF",
    "Subquery",
    "Python",
    "UserDefined",
    "Lambda",
    "InputFile",
    "MonotonicallyIncreasingID",
    "SparkPartitionID",
)
_RANDOM = ("Rand", "Randn", "Uuid", "Shuffle", "RandStr", "Uniform")
# These change how Spark runs a query, not its result.
_TRANSPARENT = (
    "SubqueryAlias",
    "ResolvedHint",
    "Repartition",
    "RepartitionByExpression",
    "RebalancePartitions",
)
_JOINS = {
    "INNER",
    "CROSS",
    "LEFT OUTER",
    "RIGHT OUTER",
    "FULL OUTER",
    "LEFT SEMI",
    "LEFT ANTI",
}


class Query(NamedTuple):
    """A SELECT, or the name of something to select from, and its columns.

    `columns` holds the plan's id of each output column and its name in the SQL.
    """

    text: str
    columns: list[tuple[int, str]]
    is_name: bool = False

    @property
    def source(self) -> str:
        """For use after FROM."""
        return self.text if self.is_name else f"(\n{self.text}\n)"

    @property
    def names(self) -> dict[int, str]:
        return {key: q(name) for key, name in self.columns}


def unsupported(what: str) -> ConfigurationError:
    return ConfigurationError(
        f"generate_sql() cannot turn {what} into SQL. Write that step with "
        "spark.sql(), or save its result as a table and read that"
    )


def simple_name(node: Any) -> str:
    name: str = node.getClass().getSimpleName()
    return name.rstrip("$")


def items(sequence: Any) -> list[Any]:
    """A Scala sequence as a list."""
    return [sequence.apply(i) for i in range(sequence.size())]


def output(node: Any) -> list[tuple[int, str]]:
    return [(a.exprId().id(), a.name()) for a in items(node.output())]


def unique_names(columns: list[tuple[int, str]]) -> list[tuple[int, str]]:
    """Rename repeated columns, which nothing outside a subquery could refer to."""
    seen: set[str] = set()
    result = []
    for key, name in columns:
        unique = name
        number = 2
        while unique.lower() in seen:
            unique = f"{name}_{number}"
            number += 1
        seen.add(unique.lower())
        result.append((key, unique))
    return result


class PlanConverter:
    """`known` returns the query for a plan that needs no conversion, or None."""

    def __init__(self, jvm: Any, known: Callable[[Any], Query | None]) -> None:
        self.jvm = jvm
        self.known = known

    def convert(self, node: Any) -> Query:
        found = self.known(node)
        if found is not None:
            return found
        name = simple_name(node)
        if name in _TRANSPARENT:
            return self.convert(node.child())
        method = getattr(self, f"_{name.lower()}", None)
        if method is None:
            table = self._table(node)
            if table is None:
                raise unsupported(f"the operation {node.nodeName()}")
            return table
        query: Query = method(node)
        return query

    def _table(self, node: Any) -> Query | None:
        """A leaf that reads a catalog table."""
        name = simple_name(node)
        if name == "LogicalRelation":
            if node.catalogTable().isEmpty():
                raise unsupported("a read from a path, or rows without a table,")
            if self._time_travels(node):
                raise unsupported("a read of an older table version")
            table = node.catalogTable().get().identifier()
        elif name == "HiveTableRelation":
            table = node.tableMeta().identifier()
        elif name == "DataSourceV2Relation" and node.identifier().isDefined():
            identifier = node.identifier().get()
            parts = [*identifier.namespace(), identifier.name()]
            if node.catalog().isDefined():
                parts = [node.catalog().get().name(), *parts]
            return Query(".".join(map(q, parts)), output(node), is_name=True)
        else:
            return None
        return Query(table.quotedString(), output(node), is_name=True)

    def _time_travels(self, node: Any) -> bool:
        try:
            return bool(node.relation().location().isTimeTravelQuery())
        except Exception:  # noqa: BLE001 -- other file formats have no versions
            return False

    def _view(self, node: Any) -> Query:
        if node.isTempView():
            name = node.desc().identifier().quotedString()
            raise ConfigurationError(
                f"generate_sql() found the temporary view {name}, which was created "
                "outside the table's function. Create it in a step"
            )
        name = node.desc().identifier().quotedString()
        return Query(name, output(node), is_name=True)

    # Each method below is named after a Catalyst operator.

    def _project(self, node: Any) -> Query:
        child = self.convert(node.child())
        return self._select(node.projectList(), child)

    def _filter(self, node: Any) -> Query:
        child = self.convert(node.child())
        condition = self.expression(node.condition(), child.names)
        return self._all(child, f"WHERE {condition}")

    def _aggregate(self, node: Any) -> Query:
        child = self.convert(node.child())
        groups = [
            self._not_literal(e, child.names) for e in items(node.groupingExpressions())
        ]
        by = f"\nGROUP BY {', '.join(groups)}" if groups else ""
        selected = self._select(node.aggregateExpressions(), child)
        return selected._replace(text=selected.text + by)

    def _window(self, node: Any) -> Query:
        child = self.convert(node.child())
        return self._select(node.windowExpressions(), child, keep=True)

    def _distinct(self, node: Any) -> Query:
        child = self.convert(node.child())
        return self._all(child, "", "SELECT DISTINCT")

    def _deduplicate(self, node: Any) -> Query:
        child = self.convert(node.child())
        keys = {a.exprId().id() for a in items(node.keys())}
        if keys >= {key for key, _ in child.columns}:
            return self._all(child, "", "SELECT DISTINCT")
        by = ", ".join(child.names[k] for k in sorted(keys))
        names = ", ".join(child.names.values())
        text = f"""SELECT {names} FROM (
  SELECT *, row_number() OVER (PARTITION BY {by} ORDER BY {by}) AS loadx_number
  FROM {child.source}
)
WHERE loadx_number = 1"""  # noqa: S608 -- all identifiers are quoted
        return Query(text, child.columns)

    def _join(self, node: Any) -> Query:
        kind = node.joinType().sql()
        if kind not in _JOINS:
            raise unsupported(f"a {kind} join")
        left, right = self.convert(node.left()), self.convert(node.right())
        sides = {key: f"l.{name}" for key, name in left.names.items()}
        sides |= {key: f"r.{name}" for key, name in right.names.items()}
        on = ""
        if node.condition().isDefined():
            on = f"\n  ON {self.expression(node.condition().get(), sides)}"
        elif kind != "CROSS":
            on = "\n  ON true"
        kept = left.columns
        if kind not in ("LEFT SEMI", "LEFT ANTI"):
            kept = [*left.columns, *right.columns]
        columns = unique_names(kept)
        select = ",\n  ".join(f"{sides[key]} AS {q(name)}" for key, name in columns)
        text = (
            f"SELECT\n  {select}\nFROM {left.source} AS l\n"
            f"{kind} JOIN {right.source} AS r{on}"
        )
        return Query(text, columns)

    def _union(self, node: Any) -> Query:
        return self._combine(node, "UNION ALL")

    def _except(self, node: Any) -> Query:
        return self._combine(node, "EXCEPT ALL" if node.isAll() else "EXCEPT")

    def _intersect(self, node: Any) -> Query:
        return self._combine(node, "INTERSECT ALL" if node.isAll() else "INTERSECT")

    def _combine(self, node: Any, operator: str) -> Query:
        queries = [self.convert(child) for child in items(node.children())]
        parts = [
            f"(SELECT {', '.join(query.names.values())} FROM {query.source})"  # noqa: S608 -- all identifiers are quoted
            for query in queries
        ]
        ids = [key for key, _ in output(node)]
        names = [name for _, name in queries[0].columns]
        return Query(f"\n{operator}\n".join(parts), list(zip(ids, names, strict=True)))

    def _sort(self, node: Any) -> Query:
        child = self.convert(node.child())
        order = []
        for item in items(node.order()):
            self._not_literal(item.child(), child.names)
            order.append(self.expression(item, child.names))
        by = "ORDER BY" if getattr(node, "global")() else "SORT BY"
        return self._all(child, f"{by} {', '.join(order)}")

    def _globallimit(self, node: Any) -> Query:
        inner = node.child()
        if simple_name(inner) != "LocalLimit":
            raise unsupported("this limit")
        # In the same SELECT as a sort, which would otherwise have no effect.
        child = self.convert(inner.child())
        limit = f"LIMIT {self.expression(node.limitExpr(), {})}"
        if simple_name(inner.child()) == "Sort" and not child.is_name:
            return child._replace(text=f"{child.text}\n{limit}")
        return self._all(child, limit)

    def _generate(self, node: Any) -> Query:
        child = self.convert(node.child())
        generator = self.expression(node.generator(), child.names)
        generated = [(a.exprId().id(), a.name()) for a in items(node.generatorOutput())]
        columns = unique_names([*child.columns, *generated])
        new = columns[len(child.columns) :]
        view = "LATERAL VIEW OUTER" if node.outer() else "LATERAL VIEW"
        text = (
            f"SELECT *\nFROM {child.source}\n{view} {generator} loadx_generated "
            f"AS {', '.join(q(name) for _, name in new)}"
        )
        return Query(text, columns)

    def _all(self, child: Query, clause: str, select: str = "SELECT") -> Query:
        names = ", ".join(child.names.values())
        text = f"{select} {names}\nFROM {child.source}"
        return Query(f"{text}\n{clause}" if clause else text, child.columns)

    def _select(self, expressions: Any, child: Query, keep: bool = False) -> Query:
        found = items(expressions)
        kept = child.columns if keep else []
        columns = unique_names([*kept, *((e.exprId().id(), e.name()) for e in found)])
        parts = [child.names[key] for key, _ in kept]
        for expression, (_, name) in zip(found, columns[len(kept) :], strict=True):
            is_alias = simple_name(expression) == "Alias"
            value = self.expression(
                expression.child() if is_alias else expression, child.names
            )
            parts.append(value if value == q(name) else f"{value} AS {q(name)}")
        select = ",\n  ".join(parts)
        return Query(f"SELECT\n  {select}\nFROM {child.source}", columns)

    def _not_literal(self, expression: Any, names: dict[int, str]) -> str:
        """Reject constants in GROUP BY and ORDER BY, where 1 means the first column."""
        if expression.foldable():
            raise unsupported("grouping or sorting by a constant")
        return self.expression(expression, names)

    def expression(self, expression: Any, names: dict[int, str]) -> str:
        """SQL of an expression, with its columns replaced by `names`."""
        text: str = self._rename(expression, names).sql()
        for key, name in names.items():
            text = text.replace(_placeholder(key), name)
        return text

    def _rename(self, expression: Any, names: dict[int, str]) -> Any:
        """Put a placeholder in every column. Its SQL has the wrong qualifier."""
        kind = simple_name(expression)
        if kind in _RANDOM or any(part in kind for part in _UNSUPPORTED_EXPRESSIONS):
            raise unsupported(f"the function {expression.prettyName()}")
        if kind == "AttributeReference":
            key = expression.exprId().id()
            if key not in names:
                raise unsupported(f"the column {expression.name()} in this place")
            none = self._sequence([])
            return expression.withName(_placeholder(key)).withQualifier(none)
        children = items(expression.children())
        if not children:
            return expression
        renamed = [self._rename(child, names) for child in children]
        result = expression.withNewChildren(self._sequence(renamed))
        if kind == "CreateNamedStruct":
            # Its SQL would be struct(...), which loses the names of the fields.
            catalyst = self.jvm.org.apache.spark.sql.catalyst.analysis
            result.unsetTagValue(catalyst.FunctionRegistry.FUNC_ALIAS())
        return result

    def _sequence(self, values: list[Any]) -> Any:
        array = self.jvm.java.util.ArrayList()
        for value in values:
            array.add(value)
        return self.jvm.PythonUtils.toSeq(array)


def _placeholder(key: int) -> str:
    return f"loadx_column_{key}_"
