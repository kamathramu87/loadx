"""Convert the plan of a Spark Connect DataFrame to SQL.

Databricks serverless and shared compute use Spark Connect. Its plan holds the steps as
the user wrote them, so names are resolved here, by the rules of Spark. Anything that
is not known to have the same result in SQL raises an error.
"""

from __future__ import annotations

import re
from dataclasses import dataclass, replace
from typing import TYPE_CHECKING, Any

from pyspark.sql.types import (
    BooleanType,
    DoubleType,
    FloatType,
    NumericType,
    StringType,
)

from loadx.utils.connect_expressions import (
    Column,
    ExpressionConverter,
    find,
    literal,
    parts_of,
    plan_id_of,
    reject_metadata,
    sorts_rows,
    words_of,
)
from loadx.utils.delta import quote_identifier as q
from loadx.utils.delta import sql_type
from loadx.utils.plan_sql import (
    SORTED_DUPLICATES,
    SORTED_PARTITIONS,
    has_values,
    one_row_per,
    unique_names,
    unsupported,
)

if TYPE_CHECKING:
    from collections.abc import Callable, Iterable

    from pyspark.sql.types import DataType, StructType

# These change how Spark runs a query, not its result.
_TRANSPARENT = ("hint", "repartition", "repartition_by_expression")
_JOINS = {
    1: "INNER",
    2: "FULL OUTER",
    3: "LEFT OUTER",
    4: "RIGHT OUTER",
    5: "LEFT ANTI",
    6: "LEFT SEMI",
    7: "CROSS",
}
_ALIASED = re.compile(r"(?s)(.*\S)\s+AS\s+(`(?:[^`]|``)+`|\w+)\s*", re.IGNORECASE)


@dataclass(frozen=True)
class ConnectQuery:
    """A SELECT, or the name of something to select from, and its columns."""

    text: str
    columns: list[Column]
    is_name: bool = False

    @property
    def source(self) -> str:
        """For use after FROM."""
        return self.text if self.is_name else f"(\n{self.text}\n)"

    @property
    def names(self) -> list[str]:
        return [column.sql for column in self.columns]

    @property
    def is_renamed(self) -> bool:
        return any(c.sql != q(c.name) for c in self.columns)


class ConnectConverter:
    """`known` returns the query for a step that needs no conversion, or None.

    `view` returns the plan of a temporary view that the steps made, or None.
    """

    def __init__(
        self,
        schema: Callable[[Any], StructType],
        known: Callable[[Any], ConnectQuery | None],
        view: Callable[[str], Any],
    ) -> None:
        self.schema = schema
        self.known = known
        self.view = view

    def convert(self, relation: Any) -> ConnectQuery:
        query = self.known(relation)
        if query is None:
            kind = relation.WhichOneof("rel_type")
            if kind in _TRANSPARENT:
                query = self.convert(getattr(relation, kind).input)
            else:
                method = getattr(self, f"_{kind}", None)
                if method is None:
                    raise unsupported(f"the operation {kind}")
                query = method(relation, getattr(relation, kind))
        # References such as df.id name the plan of df.
        plan_id = relation.common.plan_id
        columns = [
            replace(c, origins=c.origins | {(plan_id, c.name.lower())})
            for c in query.columns
        ]
        return replace(query, columns=columns)

    def from_schema(self, relation: Any, text: str) -> ConnectQuery:
        return ConnectQuery(text, _new(self.schema(relation).names))

    # Each method below is named after a field of the Relation message.

    def _read(self, relation: Any, read: Any) -> ConnectQuery:
        if read.WhichOneof("read_type") != "named_table" or read.is_streaming:
            raise unsupported("a read from a path")
        if read.named_table.options:
            raise unsupported("a read with options")
        name = read.named_table.unparsed_identifier
        parts = parts_of(name)
        if len(parts) == 1:
            plan = self.view(parts[0])
            if plan is not None:
                view = self.convert(plan)
                name = frozenset({(parts[0].lower(),)})
                columns = [replace(c, qualifiers=name) for c in view.columns]
                return replace(view, columns=columns)
        query = self.from_schema(relation, ".".join(map(q, parts)))
        lower = tuple(part.lower() for part in parts)
        qualifiers = frozenset(lower[i:] for i in range(len(lower)))
        columns = [replace(c, qualifiers=qualifiers) for c in query.columns]
        return ConnectQuery(query.text, columns, is_name=True)

    def _subquery_alias(self, _: Any, alias: Any) -> ConnectQuery:
        query = self.convert(alias.input)
        qualifiers = frozenset({(alias.alias.lower(),)})
        columns = [replace(c, qualifiers=qualifiers) for c in query.columns]
        return replace(query, columns=columns)

    def _project(self, relation: Any, project: Any) -> ConnectQuery:
        if not project.HasField("input"):
            raise unsupported("a selection without a table")
        child = self.convert(project.input)
        items: list[tuple[Column | None, Any]] = []
        for expression in project.expressions:
            star = self._star(expression, child)
            if star is None:
                items.append((None, expression))
            else:
                items.extend((column, None) for column in star)
        return self._select(relation, child, items)

    def _star(self, expression: Any, child: ConnectQuery) -> list[Column] | None:
        """The columns that a star stands for."""
        kind = expression.WhichOneof("expr_type")
        text = expression.expression_string.expression.strip()
        if kind == "expression_string" and text == "*":
            return child.columns
        if kind != "unresolved_star":
            return None
        star = expression.unresolved_star
        plan_id = plan_id_of(star)
        if plan_id is not None:
            return [c for c in child.columns if plan_id in {p for p, _ in c.origins}]
        if not star.HasField("unparsed_target"):
            return child.columns
        target = star.unparsed_target.removesuffix(".*")
        qualifier = tuple(part.lower() for part in parts_of(target))
        found = [c for c in child.columns if qualifier in c.qualifiers]
        if not found:
            raise unsupported(f"the star {star.unparsed_target}")
        return found

    def _select(
        self, relation: Any, child: ConnectQuery, items: list[tuple[Column | None, Any]]
    ) -> ConnectQuery:
        """SELECT columns that stay the same and new expressions."""
        converter = ExpressionConverter(child.columns)
        kept = [column or _same_column(e, child) for column, e in items]
        names = [column.name if column else "" for column in kept]
        if not all(names):
            # Spark names the other expressions, one or more columns for each.
            names = self.schema(relation).names
        selected: list[tuple[str, int]] = []
        for column, (_, expression) in zip(kept, items, strict=True):
            sql, width = (column.sql, 1) if column else _item(converter, expression)
            selected.append((sql, width))
        if sum(width for _, width in selected) != len(names):
            raise unsupported("an expression that gives several columns")
        columns = _new(names)
        lines, position = [], 0
        for index, (sql, width) in enumerate(selected):
            new = columns[position : position + width]
            old = kept[index]
            if old is not None:
                columns[position] = replace(old, sql=new[0].sql)
            lines.append(_named(sql, new))
            position += width
        text = f"SELECT\n  {_join(lines)}\nFROM {child.source}"
        return ConnectQuery(text, columns)

    def _with_columns(self, _: Any, with_columns: Any) -> ConnectQuery:
        child = self.convert(with_columns.input)
        converter = ExpressionConverter(child.columns)
        new: dict[str, tuple[str, str]] = {}
        for alias in with_columns.aliases:
            if len(alias.name) != 1:
                raise unsupported("withColumn() with several names")
            new[alias.name[0].lower()] = alias.name[0], converter.convert(alias.expr)
        items: list[tuple[str, Column]] = []
        added = dict(new)
        for column in child.columns:
            if column.name.lower() in new:
                name, sql = new[column.name.lower()]
                added.pop(name.lower(), None)
                items.append((sql, Column("", name)))
            else:
                items.append((column.sql, column))
        items += [(sql, Column("", name)) for name, sql in added.values()]
        return _selection(child, items)

    def _with_columns_renamed(self, _: Any, renamed: Any) -> ConnectQuery:
        child = self.convert(renamed.input)
        pairs = list(renamed.rename_columns_map.items())
        pairs += [(r.col_name, r.new_col_name) for r in getattr(renamed, "renames", [])]
        columns = child.columns
        for old, new in pairs:
            columns = [
                (Column(c.sql, new) if c.name.lower() == old.lower() else c)
                for c in columns
            ]
        return _selection(child, [(c.sql, c) for c in columns])

    def _to_df(self, _: Any, to_df: Any) -> ConnectQuery:
        child = self.convert(to_df.input)
        pairs = zip(child.columns, to_df.column_names, strict=True)
        return _selection(child, [(c.sql, Column("", name)) for c, name in pairs])

    def _drop(self, _: Any, drop: Any) -> ConnectQuery:
        child = self.convert(drop.input)
        names = {name.lower() for name in drop.column_names}
        dropped = {c.sql for c in child.columns if c.name.lower() in names}
        for expression in drop.columns:
            if expression.WhichOneof("expr_type") != "unresolved_attribute":
                raise unsupported("drop() of an expression")
            column = _same_column(expression, child)
            if column is None:
                raise unsupported("drop() of an unknown column")
            dropped.add(column.sql)
        kept = [(c.sql, c) for c in child.columns if c.sql not in dropped]
        return _selection(child, kept)

    def _filter(self, _: Any, filter_: Any) -> ConnectQuery:
        child = self.convert(filter_.input)
        condition = ExpressionConverter(child.columns).convert(filter_.condition)
        return _all(child, f"WHERE {condition}")

    def _sort(self, _: Any, sort: Any) -> ConnectQuery:
        if not sort.is_global:
            raise unsupported(SORTED_PARTITIONS)
        child = self.convert(sort.input)
        order = ExpressionConverter(child.columns).order(sort.order)
        return _all(child, f"ORDER BY {order}")

    def _limit(self, _: Any, limit: Any) -> ConnectQuery:
        child = self.convert(limit.input)
        # In the same SELECT as a sort, which would otherwise have no effect.
        if limit.input.WhichOneof("rel_type") == "sort" and not child.is_name:
            return replace(child, text=f"{child.text}\nLIMIT {limit.limit}")
        return _all(child, f"LIMIT {limit.limit}")

    def _deduplicate(self, _: Any, deduplicate: Any) -> ConnectQuery:
        if deduplicate.within_watermark:
            raise unsupported("dropDuplicatesWithinWatermark()")
        child = self.convert(deduplicate.input)
        names = {name.lower() for name in deduplicate.column_names}
        keys = [c.sql for c in child.columns if c.name.lower() in names]
        if deduplicate.all_columns_as_keys or len(keys) == len(child.columns):
            return _all(child, "", "SELECT DISTINCT")
        if self._is_sorted(deduplicate.input):
            raise unsupported(SORTED_DUPLICATES)
        return replace(
            child, text=one_row_per(keys, child.names, child.source), is_name=False
        )

    def _is_sorted(self, relation: Any) -> bool:
        """Whether a sort decides the order of the rows, through steps that keep it."""
        while relation is not None:
            kind = relation.WhichOneof("rel_type")
            message = getattr(relation, kind)
            if kind == "sort":
                return True
            if kind == "sql":
                views = filter(None, map(self.view, words_of(message.query)))
                return sorts_rows(message.query) or any(map(self._is_sorted, views))
            if kind == "with_relations":
                used = [message.root, *message.references]
                return any(map(self._is_sorted, used))
            if kind == "read":
                name = message.named_table.unparsed_identifier
                relation = self.view(name)
            elif kind in ("aggregate", "deduplicate"):
                return False
            else:
                relation = getattr(message, "input", None)
        return False

    def _aggregate(self, relation: Any, aggregate: Any) -> ConnectQuery:
        if aggregate.group_type != 1:
            raise unsupported("rollup(), cube() or pivot()")
        child = self.convert(aggregate.input)
        groups = aggregate.grouping_expressions
        converter = ExpressionConverter(child.columns)
        # The same groups in both places, without the names of new columns.
        by = converter.keys(_unaliased(e) for e in groups)
        items: list[tuple[Column | None, Any]]
        items = [(None, e) for e in [*groups, *aggregate.aggregate_expressions]]
        query = self._select(relation, child, items)
        if by:
            return replace(query, text=f"{query.text}\nGROUP BY {', '.join(by)}")
        columns = {column.name.lower() for column in child.columns}
        if not any(_reads_rows(e, columns) for e in aggregate.aggregate_expressions):
            raise unsupported("a total without an aggregate function")
        return query

    def _join(self, _: Any, join: Any) -> ConnectQuery:
        if join.join_type not in _JOINS:
            raise unsupported("this join")
        kind = _JOINS[join.join_type]
        left, right = self.convert(join.left), self.convert(join.right)
        left_side = [c.on("l") for c in left.columns]
        right_side = [c.on("r") for c in right.columns]
        both = [*left_side, *right_side]
        only_left = kind in ("LEFT ANTI", "LEFT SEMI")
        items = [(c.sql, c) for c in (left_side if only_left else both)]
        condition = "" if kind == "CROSS" else "\n  ON true"
        if join.using_columns:
            keys = [
                (find(q(name), left_side)[0], find(q(name), right_side)[0])
                for name in join.using_columns
            ]
            tests = [f"{one.sql} = {other.sql}" for one, other in keys]
            condition = f"\n  ON {' AND '.join(tests)}"
            kind = "INNER" if kind == "CROSS" else kind
            if not only_left:
                items = _using(kind, keys, both)
        elif join.HasField("join_condition"):
            test = ExpressionConverter(both).convert(join.join_condition)
            condition = f"\n  ON {test}"
            kind = "INNER" if kind == "CROSS" else kind
        source = f"{left.source} AS l\n{kind} JOIN {right.source} AS r{condition}"
        return _selection(ConnectQuery(source, [], is_name=True), items)

    def _set_op(self, _: Any, set_op: Any) -> ConnectQuery:
        operators = {1: "INTERSECT", 2: "UNION", 3: "EXCEPT"}
        if set_op.set_op_type not in operators:
            raise unsupported("this set operation")
        operator = operators[set_op.set_op_type] + (" ALL" if set_op.is_all else "")
        left, right = self.convert(set_op.left_input), self.convert(set_op.right_input)
        first, second, names = left.names, right.names, [c.name for c in left.columns]
        if set_op.by_name:
            first, second, names = self._by_name(set_op, left, right)
        columns = _new(names)
        parts = [
            f"(SELECT {', '.join(part)} FROM {query.source})"  # noqa: S608 -- all identifiers are quoted
            for part, query in (
                ([_named(s, [c]) for s, c in zip(first, columns, strict=True)], left),
                (second, right),
            )
        ]
        return ConnectQuery(f"\n{operator}\n".join(parts), columns)

    def _by_name(
        self, set_op: Any, left: ConnectQuery, right: ConnectQuery
    ) -> tuple[list[str], list[str], list[str]]:
        others = {c.name.lower(): c for c in right.columns}
        ours = {c.name.lower() for c in left.columns}
        if len(others) < len(right.columns) or len(ours) < len(left.columns):
            raise unsupported("unionByName() with repeated columns")
        extra = [c for name, c in others.items() if name not in ours]
        missing = ours - set(others)
        if (extra or missing) and not set_op.allow_missing_columns:
            raise unsupported("unionByName() with different columns")
        if set_op.allow_missing_columns:
            self._require_flat(set_op)
        first = [*left.names, *("NULL" for _ in extra)]
        second = [
            others[c.name.lower()].sql if c.name.lower() in others else "NULL"
            for c in left.columns
        ]
        names = [c.name for c in [*left.columns, *extra]]
        return first, [*second, *(c.sql for c in extra)], names

    def _require_flat(self, set_op: Any) -> None:
        """Spark also adds missing fields inside structs, which SQL cannot do."""
        for side in (set_op.left_input, set_op.right_input):
            types = [field.dataType.simpleString() for field in self.schema(side)]
            if any("struct<" in type_ for type_ in types):
                raise unsupported("allowMissingColumns=True with struct columns")

    def _fill_na(self, _: Any, fill: Any) -> ConnectQuery:
        child = self.convert(fill.input)
        types = [field.dataType for field in self.schema(fill.input)]
        wanted = [parts_of(name)[0].lower() for name in fill.cols]
        items = []
        for column, type_ in zip(child.columns, types, strict=True):
            value = fill.values[0]
            applies = not wanted or column.name.lower() in wanted
            if applies and wanted and len(fill.values) > 1:
                value = fill.values[wanted.index(column.name.lower())]
            # Values given for each column are cast. One for all skips other types.
            fits = len(fill.values) > 1 or _fits(value, type_)
            if not applies or not fits:
                items.append((column.sql, column))
                continue
            old = column.sql
            if isinstance(type_, (FloatType, DoubleType)):
                old = f"nanvl({old}, NULL)"
            sql = f"coalesce({old}, CAST({literal(value)} AS {sql_type(type_)}))"
            items.append((sql, Column("", column.name)))
        return _selection(child, items)

    def _drop_na(self, _: Any, drop: Any) -> ConnectQuery:
        child = self.convert(drop.input)
        types = [field.dataType for field in self.schema(drop.input)]
        wanted = {parts_of(name)[0].lower() for name in drop.cols}
        columns = []
        for column, type_ in zip(child.columns, types, strict=True):
            if wanted and column.name.lower() not in wanted:
                continue
            columns.append((column.sql, isinstance(type_, (FloatType, DoubleType))))
        every = not drop.HasField("min_non_nulls")
        return _all(
            child, has_values(columns, len(columns) if every else drop.min_non_nulls)
        )


def _join(lines: Iterable[str]) -> str:
    return ",\n  ".join(lines)


def _new(names: list[str]) -> list[Column]:
    """New columns, with other names in SQL where one is repeated."""
    unique = unique_names(list(enumerate(names)))
    return [Column(q(sql), names[index]) for index, sql in unique]


def _named(sql: str, columns: list[Column]) -> str:
    if len(columns) > 1:
        return f"{sql} AS ({', '.join(c.sql for c in columns)})"
    return sql if sql == columns[0].sql else f"{sql} AS {columns[0].sql}"


def _selection(child: ConnectQuery, items: list[tuple[str, Column]]) -> ConnectQuery:
    """SELECT expressions whose names are known. Columns keep what they are called."""
    if not items:
        raise unsupported("a DataFrame without columns")
    new = _new([column.name for _, column in items])
    lines = [_named(sql, [c]) for (sql, _), c in zip(items, new, strict=True)]
    columns = [
        replace(old, sql=column.sql)
        for (_, old), column in zip(items, new, strict=True)
    ]
    return ConnectQuery(f"SELECT\n  {_join(lines)}\nFROM {child.source}", columns)


def _all(child: ConnectQuery, clause: str, select: str = "SELECT") -> ConnectQuery:
    text = f"{select} {', '.join(child.names)}\nFROM {child.source}"
    text = f"{text}\n{clause}" if clause else text
    return ConnectQuery(text, child.columns)


def _unaliased(expression: Any) -> Any:
    while expression.WhichOneof("expr_type") == "alias":
        expression = expression.alias.expr
    return expression


def _item(converter: ExpressionConverter, expression: Any) -> tuple[str, int]:
    """SQL of a selected expression without its name, and how many columns it gives."""
    kind = expression.WhichOneof("expr_type")
    if kind == "alias":
        return converter.convert(expression.alias.expr), len(expression.alias.name)
    if kind != "expression_string":
        return converter.convert(expression), 1
    sql = converter.text(expression.expression_string.expression)
    if "--" in sql:
        sql += "\n"
    else:
        named = _ALIASED.fullmatch(sql)
        # Not the end of a cast, which has a closing bracket.
        if named:
            sql = named[1]
    return sql, 1


def _same_column(expression: Any, child: ConnectQuery) -> Column | None:
    """The column that an expression only passes on, if it does."""
    if expression.WhichOneof("expr_type") != "unresolved_attribute":
        return None
    attribute = expression.unresolved_attribute
    reject_metadata(attribute)
    name = attribute.unparsed_identifier
    column, fields = find(name, child.columns, plan_id_of(attribute))
    # Spark names it as the user wrote it, which can be in another case.
    return None if fields else replace(column, name=parts_of(name)[-1])


def _using(
    kind: str, keys: list[tuple[Column, Column]], both: list[Column]
) -> list[tuple[str, Column]]:
    """The keys once, then the other columns of both sides."""
    items = []
    for one, other in keys:
        if kind == "FULL OUTER":
            items.append((f"coalesce({one.sql}, {other.sql})", Column("", one.name)))
        else:
            key = other if kind == "RIGHT OUTER" else one
            items.append((key.sql, key))
    used = {column.sql for pair in keys for column in pair}
    return items + [(c.sql, c) for c in both if c.sql not in used]


def _reads_rows(expression: Any, columns: set[str]) -> bool:
    """Whether a total has a function of the rows, as Spark requires for a column."""
    message = str(_unaliased(expression))
    if any(
        part in message
        for part in ("unresolved_attribute", "unresolved_star", 'function_name: "count')
    ):
        return True
    for text in re.findall(r'\bexpression: "(.*)"', message):
        named = _ALIASED.fullmatch(text)
        text = named[1] if named else text
        if words_of(text) & columns or re.search(r"(?i)\bcount\s*\(", text):
            return True
    return False


def _fits(value: Any, data_type: DataType) -> bool:
    """Whether fillna() uses a value for a column of this type."""
    kind = value.WhichOneof("literal_type")
    if kind == "string":
        return isinstance(data_type, StringType)
    if kind == "boolean":
        return isinstance(data_type, BooleanType)
    return isinstance(data_type, NumericType)
