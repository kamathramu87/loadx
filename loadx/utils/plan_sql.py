"""Convert the analysed plan of a DataFrame back to SQL.

Works on classic Spark, whose plan is reachable from Python. Each supported operation
becomes one SELECT. Anything else raises an error rather than a guess.
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Any, NamedTuple
from uuid import uuid4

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
_NESTED_TYPES = ("ArrayType", "MapType", "StructType")
# Functions with an IGNORE NULLS option, which Spark leaves out of their SQL.
_OFFSETS = ("Lag", "Lead")
_POSITIONS = ("First", "Last", "NthValue")
# These change how Spark runs a query, not its result.
_TRANSPARENT = (
    "SubqueryAlias",
    "ResolvedHint",
    "Repartition",
    "RepartitionByExpression",
    "RebalancePartitions",
)
_KEEP_ORDER = (
    *_TRANSPARENT,
    "Project",
    "Filter",
    "Window",
    "GlobalLimit",
    "LocalLimit",
    "View",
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


SORTED_DUPLICATES = (
    "dropDuplicates() after a sort, which keeps a row that depends on partitions,"
)
SORTED_PARTITIONS = "sortWithinPartitions(), whose effect depends on partitions,"


def has_values(columns: list[tuple[str, bool]], least: int) -> str:
    """WHERE clause of dropna(), for columns and whether they can hold NaN."""
    tests = [
        (
            f"({name} IS NOT NULL AND NOT isnan({name}))"
            if can_be_nan
            else f"{name} IS NOT NULL"
        )
        for name, can_be_nan in columns
    ]
    if least == len(tests):
        return f"WHERE {' AND '.join(tests)}"
    counts = " + ".join(f"CAST({test} AS INT)" for test in tests)
    return f"WHERE {counts} >= {least}"


def one_row_per(keys: list[str], names: list[str], source: str) -> str:
    by = ", ".join(keys)
    return f"""SELECT {", ".join(names)} FROM (
  SELECT *, row_number() OVER (PARTITION BY {by} ORDER BY {by}) AS loadx_number
  FROM {source}
)
WHERE loadx_number = 1"""  # noqa: S608 -- all identifiers are quoted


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
    given = {name.lower() for _, name in columns}
    seen: set[str] = set()
    result = []
    for key, name in columns:
        unique = name
        number = 2
        while unique.lower() in seen or (unique != name and unique.lower() in given):
            unique = f"{name}_{number}"
            number += 1
        seen.add(unique.lower())
        result.append((key, unique))
    return result


class PlanConverter:
    """`known` returns the query for a plan that needs no conversion, or None."""

    def __init__(
        self,
        spark: Any,
        known: Callable[[Any], Query | None],
        views: set[str] | None = None,
    ) -> None:
        self.known = known
        # Temporary views that the steps made.
        self.views = views or set()
        self.expressions = ExpressionConverter(spark)
        self.expression = self.expressions.convert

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
            if not node.options().isEmpty():
                raise unsupported("a read with options")
            identifier = node.identifier().get()
            parts = [*identifier.namespace(), identifier.name()]
            if node.catalog().isDefined():
                parts = [node.catalog().get().name(), *parts]
            return Query(".".join(map(q, parts)), output(node), is_name=True)
        else:
            return None
        return Query(table.quotedString(), output(node), is_name=True)

    def _time_travels(self, node: Any) -> bool:
        relation = node.relation()
        if "Delta" not in simple_name(relation.fileFormat()):
            return False
        try:
            return bool(relation.location().isTimeTravelQuery())
        except Exception as error:
            raise unsupported("this Delta table, whose version is unknown,") from error

    def _view(self, node: Any) -> Query:
        if node.isTempView() and node.desc().identifier().table().lower() in self.views:
            return self.convert(node.child())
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
        if simple_name(node.condition()) == "AtLeastNNonNulls":  # From dropna()
            columns = [
                (
                    self.expression(column, child.names),
                    simple_name(column.dataType()) in ("FloatType", "DoubleType"),
                )
                for column in items(node.condition().children())
            ]
            return self._all(child, has_values(columns, node.condition().n()))
        condition = self.expression(node.condition(), child.names)
        return self._all(child, f"WHERE {condition}")

    def _aggregate(self, node: Any) -> Query:
        child = self.convert(node.child())
        groups = [
            self._not_literal(e, child.names) for e in items(node.groupingExpressions())
        ]
        if not groups and not any(map(_aggregates, items(node.aggregateExpressions()))):
            raise unsupported("a total without an aggregate function")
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
        if self._is_sorted(node.child()):
            raise unsupported(SORTED_DUPLICATES)
        by = [child.names[k] for k in sorted(keys)]
        text = one_row_per(by, list(child.names.values()), child.source)
        return Query(text, child.columns)

    def _is_sorted(self, node: Any) -> bool:
        while simple_name(node) in _KEEP_ORDER:
            node = node.child()
        return simple_name(node) == "Sort"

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
        if not getattr(node, "global")():
            raise unsupported(SORTED_PARTITIONS)
        child = self.convert(node.child())
        order = []
        for item in items(node.order()):
            self._not_literal(item.child(), child.names)
            value = self.expression(item.child(), child.names)
            nulls = item.nullOrdering().sql()
            order.append(f"{value} {item.direction().sql()} {nulls}")
        return self._all(child, f"ORDER BY {', '.join(order)}")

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
        for argument in items(node.generator().children()):
            self.expression(argument, child.names)
        generator = self.expressions.convert(node.generator(), child.names, check=False)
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


def _aggregates(expression: Any) -> bool:
    kind = simple_name(expression)
    return kind == "AggregateExpression" or any(
        map(_aggregates, items(expression.children()))
    )


def _ignores_nulls(expression: Any) -> bool:
    if simple_name(expression) in _OFFSETS:
        return bool(expression.ignoreNulls())
    if simple_name(expression) != "AggregateExpression":
        return False
    # First() and the like are parts of the aggregate around them.
    function = expression.aggregateFunction()
    return simple_name(function) in _POSITIONS and bool(function.ignoreNulls())


class ExpressionConverter:
    """Expressions to SQL, using the SQL that Spark itself gives them.

    That SQL is meant for messages and can leave details out, such as IGNORE NULLS. So
    it is parsed again, and must give the expression that it came from.
    """

    def __init__(self, spark: Any) -> None:
        self.jvm = spark._jvm
        self.state = spark._jsparkSession.sessionState()
        self.catalyst = self.jvm.org.apache.spark.sql.catalyst
        # Random, so that no text in the user's data can look like a placeholder.
        self.prefix = f"loadx_{uuid4().hex}"

    def convert(
        self, expression: Any, names: dict[int, str], *, check: bool = True
    ) -> str:
        """SQL of an expression, with its columns replaced by `names`."""
        for by_name in (True, False):
            tree = _Tree(names, by_name)
            try:
                text: str = self._rename(expression, tree).sql()
            except ConfigurationError:
                # After a self join, arguments can be columns of the other side.
                if by_name:
                    continue
                raise
            # The last ones contain the ones before them.
            for name, part in reversed(tree.parts.items()):
                text = text.replace(name, part)
            if not check or self._gives(text, expression, list(tree.columns.values())):
                for key in tree.columns:
                    text = text.replace(self._placeholder(key), names[key])
                return text
        raise unsupported(f"the expression {expression.sql()}")

    def _placeholder(self, key: int) -> str:
        return f"{self.prefix}_{key}_"

    def _rename(self, expression: Any, tree: _Tree) -> Any:
        """The expression with columns and parts whose SQL is known replaced by names."""
        kind = simple_name(expression)
        if kind in _RANDOM or any(part in kind for part in _UNSUPPORTED_EXPRESSIONS):
            raise unsupported(f"the function {expression.prettyName()}")
        if kind == "AttributeReference":
            return self._column(expression, tree)
        if self._is_a(expression, "InheritAnalysisRules"):
            return self._function(expression, tree)
        children = items(expression.children())
        if not children:
            return expression
        renamed = [self._rename(child, tree) for child in children]
        result = expression.withNewChildren(self._sequence(renamed))
        if kind == "CreateNamedStruct":
            # Its SQL would be struct(...), which loses the names of the fields.
            result.unsetTagValue(self.catalyst.analysis.FunctionRegistry.FUNC_ALIAS())
        if kind == "Cast" and simple_name(expression.dataType()) in _NESTED_TYPES:
            text = f"CAST({renamed[0].sql()} AS {expression.dataType().sql()})"
            return self._part(expression, text, tree)
        if _ignores_nulls(expression):
            return self._part(expression, f"{result.sql()} IGNORE NULLS", tree)
        return result

    def _column(self, column: Any, tree: _Tree) -> Any:
        key = column.exprId().id()
        if key not in tree.names:
            raise unsupported(f"the column {column.name()} in this place")
        renamed = column.withName(self._placeholder(key))
        tree.columns[key] = renamed.withQualifier(self._sequence([]))
        return tree.columns[key]

    def _function(self, function: Any, tree: _Tree) -> Any:
        """Functions such as nvl() hold their arguments and what they stand for."""
        if not tree.by_name:
            return self._rename(function.replacement(), tree)
        arguments = [self._rename(p, tree).sql() for p in items(function.parameters())]
        text = f"{function.prettyName()}({', '.join(arguments)})"
        return self._part(function, text, tree)

    def _part(self, expression: Any, text: str, tree: _Tree) -> Any:
        """A column that stands for `text`."""
        expressions = self.catalyst.expressions
        key = expressions.NamedExpression.newExprId()
        name = f"{self.prefix}_part_{key.id()}_"
        tree.parts[name] = text
        metadata = self.jvm.org.apache.spark.sql.types.Metadata.empty()
        return expressions.AttributeReference(
            name, expression.dataType(), True, metadata, key, self._sequence([])
        )

    def _gives(self, text: str, expression: Any, columns: list[Any]) -> bool:
        """Whether Spark reads the text as the same expression."""
        expressions = self.catalyst.expressions
        plans = self.catalyst.plans.logical
        # The Scala object, as Java sees only the methods of the class.
        relation = getattr(getattr(plans, "LocalRelation$"), "MODULE$")
        rows = relation.apply(self._sequence(columns))

        def project(value: Any, key: Any) -> Any:
            none = self.jvm.scala.Option.empty()
            empty = self._sequence([])
            alias = expressions.Alias(value, "value", key, empty, none, empty)
            return plans.Project(self._sequence([alias]), rows)

        key = expressions.NamedExpression.newExprId()
        try:
            parsed = project(self.state.sqlParser().parseExpression(text), key)
            found = _value(self.state.analyzer().execute(parsed), key)
        except Exception:  # noqa: BLE001 -- whatever the reason, it is no SQL
            return False
        if found is None:
            return False
        if found.canonicalized().equals(expression.canonicalized()):
            return True
        # Constants can be written in another way, such as a cast of a string.
        fold = self.catalyst.optimizer.ConstantFolding
        one, other = (
            _value(fold.apply(project(value, key)), key).canonicalized()
            for value in (found, expression)
        )
        return bool(one.equals(other))

    def _is_a(self, value: Any, interface: str) -> bool:
        name = f"org.apache.spark.sql.catalyst.expressions.{interface}"
        return bool(self.jvm.py4j.reflection.TypeUtil.isInstanceOf(name, value))

    def _sequence(self, values: list[Any]) -> Any:
        array = self.jvm.java.util.ArrayList()
        for value in values:
            array.add(value)
        return self.jvm.PythonUtils.toSeq(array)


class _Tree:
    """What `_rename` found: columns by id, and the SQL of parts by their name."""

    def __init__(self, names: dict[int, str], by_name: bool) -> None:
        self.names = names
        self.by_name = by_name
        self.columns: dict[int, Any] = {}
        self.parts: dict[str, str] = {}


_LISTS = {
    "Project": "projectList",
    "Aggregate": "aggregateExpressions",
    "Window": "windowExpressions",
}


def _value(plan: Any, key: Any) -> Any:
    """The expression named by the alias with this id, anywhere in the plan."""
    method = _LISTS.get(simple_name(plan))
    for expression in items(getattr(plan, method)()) if method else []:
        if simple_name(expression) == "Alias" and expression.exprId().equals(key):
            return expression.child()
    for child in items(plan.children()):
        found = _value(child, key)
        if found is not None:
            return found
    return None
