"""Convert the expressions of a Spark Connect plan to SQL.

Spark Connect keeps every expression as the user wrote it, in protobuf messages. Those
are public and the same in all clients, unlike the Python classes that make them.
"""

from __future__ import annotations

import re
from dataclasses import dataclass, replace
from datetime import UTC, date, datetime, timedelta
from decimal import Decimal
from typing import TYPE_CHECKING, Any

from loadx.utils.delta import quote_identifier as q
from loadx.utils.delta import sql_type
from loadx.utils.plan_sql import unsupported
from loadx.utils.sql import string

if TYPE_CHECKING:
    from collections.abc import Sequence

    from pyspark.sql.types import DataType

_OPERATORS = {
    "==": "=",
    "=": "=",
    "!=": "<>",
    "<=>": "<=>",
    "<": "<",
    "<=": "<=",
    ">": ">",
    ">=": ">=",
    "+": "+",
    "-": "-",
    "*": "*",
    "/": "/",
    "%": "%",
    "and": "AND",
    "or": "OR",
    "&": "&",
    "|": "|",
    "^": "^",
    "like": "LIKE",
    "rlike": "RLIKE",
    "ilike": "ILIKE",
}
_PREFIXES = {"not": "NOT ", "!": "NOT ", "~": "~", "negative": "-", "-": "-"}
_RANDOM = {
    "rand",
    "random",
    "randn",
    "randstr",
    "uniform",
    "uuid",
    "shuffle",
    "monotonically_increasing_id",
    "spark_partition_id",
    "input_file_name",
    "input_file_block_start",
    "input_file_block_length",
}
# Strings and comments are matched first, so that nothing in them changes.
_NAMES = re.compile(
    r"""'(?:[^'\\]|\\.)*'|"(?:[^"\\]|\\.)*"|--[^\n]*|/\*.*?\*/"""
    r"""|(?<!\w)(?P<name>(?:`(?:[^`]|``)+`|[A-Za-z_]\w*)"""
    r"""(?:\s*\.\s*(?:`(?:[^`]|``)+`|[A-Za-z_]\w*))*)(?P<call>\s*\()?""",
    re.DOTALL,
)
_PART = re.compile(r"`((?:[^`]|``)+)`|([^.`\s]+)")


@dataclass(frozen=True)
class Column:
    """A column of a query, and everything that it can be called.

    Attributes:
        sql: How the surrounding SELECT refers to it.
        name: Its name in the DataFrame, which can be repeated there.
        origins: Its name in the plans with these ids, for references like `df.id`.
        qualifiers: Aliases and tables that can stand before its name.
    """

    sql: str
    name: str
    origins: frozenset[tuple[int, str]] = frozenset()
    qualifiers: frozenset[tuple[str, ...]] = frozenset()

    def on(self, side: str) -> Column:
        return replace(self, sql=f"{side}.{self.sql}")


_NUMBER = re.compile(r"[\s(]*[+-]?\d+[\s)]*")


def _is_renamed(column: Column) -> bool:
    """Whether SQL has another name for it, because the name is repeated."""
    return not column.sql.endswith(q(column.name))


def reject_metadata(attribute: Any) -> None:
    # Clients of Spark 3.5 do not have this field.
    if getattr(attribute, "is_metadata_column", False):
        raise unsupported(f"the metadata column {attribute.unparsed_identifier}")


def sorts_rows(sql: str) -> bool:
    """Whether a query has an ORDER BY other than that of a window or an aggregate."""
    code = _NAMES.sub(lambda m: m[0] if m["name"] else " " * len(m[0]), sql)
    for match in re.finditer(r"(?i)\border\s+by\b", code):
        depth, position = 0, match.start() - 1
        while position >= 0 and depth <= 0:
            depth += {"(": 1, ")": -1}.get(code[position], 0)
            position -= 1
        before = code[: position + 1] if depth > 0 else ""
        if not re.search(r"(?i)\b(over|within\s+group)\s*$", before):
            return True
    return False


def words_of(sql: str) -> set[str]:
    """Names in the text that are not functions, strings or comments."""
    return {
        part.lower()
        for match in _NAMES.finditer(sql)
        if match["name"] and not match["call"]
        for part in parts_of(match["name"])
    }


def parts_of(name: str) -> list[str]:
    """The parts of a name such as a.`b.c`."""
    return [
        (m[1] or "").replace("``", "`") if m[1] else m[2] for m in _PART.finditer(name)
    ]


def resolve(name: str, columns: Sequence[Column], plan_id: int | None = None) -> str:
    """SQL for a column, or a field of one, by the rules of Spark."""
    column, fields = find(name, columns, plan_id)
    return ".".join([column.sql, *map(q, fields)])


def find(
    name: str, columns: Sequence[Column], plan_id: int | None = None
) -> tuple[Column, list[str]]:
    parts = parts_of(name)
    lower = [part.lower() for part in parts]
    # The longest qualifier wins, and what follows the column are fields.
    for size in range(len(parts) - 1, -1, -1):
        qualifier, wanted = tuple(lower[:size]), lower[size]
        found = [
            column
            for column in columns
            if (not qualifier or qualifier in column.qualifiers)
            and (
                column.name.lower() == wanted
                if plan_id is None
                else (plan_id, wanted) in column.origins
            )
        ]
        if len(found) > 1:
            raise unsupported(f"the ambiguous column {name}")
        if found:
            return found[0], parts[size + 1 :]
    raise unsupported(f"the column {name} in this place")


def literal(value: Any) -> str:
    """SQL of a literal message, with the same type."""
    kind = value.WhichOneof("literal_type")
    content: Any = getattr(value, kind) if kind else None
    if kind == "null":
        type_ = _data_type(content)
        return "NULL" if type_ == "void" else f"CAST(NULL AS {type_})"
    if kind == "boolean":
        return str(content).lower()
    if kind in _NUMBERS:
        return f"CAST({string(str(content))} AS {_NUMBERS[kind]})"
    if kind == "integer":
        return f"({content})" if content < 0 else str(content)
    if kind == "string":
        return string(content)
    if kind == "binary":
        return f"X'{content.hex()}'"
    if kind == "decimal":
        # Older clients always send (10, 0), which the server then widens to fit.
        digits = Decimal(content.value).as_tuple()
        scale = max(content.scale, -int(digits.exponent))
        length = len(digits.digits) + max(int(digits.exponent), 0)
        size = f"{max(content.precision, length, scale)}, {scale}"
        return f"CAST({string(content.value)} AS DECIMAL({size}))"
    return _moment(kind, content)


def _moment(kind: str | None, content: int) -> str:
    if kind == "date":
        return f"DATE '{date(1970, 1, 1) + timedelta(days=content)}'"
    if kind in ("timestamp", "timestamp_ntz"):
        moment = datetime(1970, 1, 1, tzinfo=UTC) + timedelta(microseconds=content)
        if kind == "timestamp":
            return f"TIMESTAMP_LTZ '{moment.isoformat(' ')}'"
        return f"TIMESTAMP_NTZ '{moment.replace(tzinfo=None).isoformat(' ')}'"
    raise unsupported(f"a constant of type {kind}")


_NUMBERS = {
    "byte": "TINYINT",
    "short": "SMALLINT",
    "long": "BIGINT",
    "float": "FLOAT",
    "double": "DOUBLE",
}


def _data_type(message: Any) -> str:
    from pyspark.sql.connect.types import proto_schema_to_pyspark_data_type

    data_type: DataType = proto_schema_to_pyspark_data_type(message)
    return sql_type(data_type)


class ExpressionConverter:
    """Expressions over `columns`, the output of the query below them."""

    def __init__(
        self, columns: Sequence[Column], variables: dict[str, str] | None = None
    ) -> None:
        self.columns = columns
        # Names of lambda variables in the plan and in the SQL.
        self.variables = variables or {}

    def convert(self, expression: Any) -> str:
        kind = expression.WhichOneof("expr_type")
        method = getattr(self, f"_{kind}", None)
        if method is None:
            raise unsupported(f"the expression {kind}")
        sql: str = method(getattr(expression, kind))
        return sql

    # Each method below is named after a field of the Expression message.

    def _literal(self, value: Any) -> str:
        return literal(value)

    def _unresolved_attribute(self, column: Any) -> str:
        reject_metadata(column)
        return resolve(column.unparsed_identifier, self.columns, plan_id_of(column))

    def _unresolved_star(self, star: Any) -> str:
        if star.HasField("unparsed_target") or plan_id_of(star) is not None:
            raise unsupported("a star in this place")
        return "*"

    def _expression_string(self, value: Any) -> str:
        text = self.text(value.expression)
        # It can be next to an operator, and can end in a comment.
        end = "\n" if "--" in text else ""
        return text if text.strip() == "*" else f"({text}{end})"

    def text(self, sql: str) -> str:
        """The user's own SQL, with columns whose name changed under their new name."""

        def rename(match: re.Match[str]) -> str:
            name = match["name"]
            word = (name or "").upper()
            after_bracket = sql[: match.start()].rstrip().endswith("(")
            if word == "SELECT" or (word in ("TABLE", "VALUES") and after_bracket):
                raise unsupported("a subquery in the text of an expression")
            if name is None or match["call"]:
                return match[0]
            parts = [part.lower() for part in parts_of(name)]
            is_column = any(c.name.lower() == parts[0] for c in self.columns)
            is_qualified = any(
                tuple(parts[:size]) in column.qualifiers
                for column in self.columns
                for size in range(1, len(parts))
            )
            if not is_column and not is_qualified:
                hidden = {c.sql.lower() for c in self.columns}
                if q(parts[0]) in hidden:
                    raise unsupported(f"the column {name} in this place")
                return match[0]
            column, fields = find(name, self.columns)
            if not is_qualified and column.sql.lower() == q(parts[0]):
                return match[0]
            if not fields and "struct" in sql.lower() and _is_renamed(column):
                raise unsupported(f"a struct with the repeated column {name}")
            return ".".join([column.sql, *map(q, fields)])

        return _NAMES.sub(rename, sql)

    def _alias(self, alias: Any) -> str:
        """Only for arguments such as those of struct(), where the name matters."""
        return f"{self.convert(alias.expr)} AS {q(alias.name[0])}"

    def _cast(self, cast: Any) -> str:
        kind = cast.WhichOneof("cast_to_type")
        type_ = cast.type_str if kind == "type_str" else _data_type(cast.type)
        # 0 follows the session's settings, as CAST does.
        modes = {0: "CAST", 3: "TRY_CAST"}
        mode = getattr(cast, "eval_mode", 0)
        if mode not in modes:
            raise unsupported("this cast")
        return f"{modes[mode]}({self.convert(cast.expr)} AS {type_})"

    def _unresolved_function(self, function: Any) -> str:
        name = function.function_name.lower()
        if function.is_user_defined_function or getattr(function, "is_internal", False):
            raise unsupported(f"the function {name}")
        if name in _RANDOM:
            raise unsupported(f"the function {name}")
        if name in ("struct", "named_struct"):
            has_star = any(
                a.WhichOneof("expr_type") == "unresolved_star"
                for a in function.arguments
            )
            if has_star and any(map(_is_renamed, self.columns)):
                raise unsupported("a struct of repeated columns")
            arguments = [self._field(argument) for argument in function.arguments]
        else:
            arguments = [self.convert(argument) for argument in function.arguments]
        if not function.is_distinct:
            special = self._operator(name, arguments)
            if special is not None:
                return special
        distinct = "DISTINCT " if function.is_distinct else ""
        return f"{_function(function.function_name)}({distinct}{', '.join(arguments)})"

    def _field(self, argument: Any) -> str:
        """An argument that gives a struct field its name."""
        kind = argument.WhichOneof("expr_type")
        if kind == "expression_string":
            given, plan_id = argument.expression_string.expression.strip(), None
            named = _NAMES.fullmatch(given)
            if not named or not named["name"]:
                # Without brackets, as it can have a name of its own.
                return self.text(given) + ("\n" if "--" in given else "")
        elif kind == "unresolved_attribute":
            attribute = argument.unresolved_attribute
            given, plan_id = attribute.unparsed_identifier, plan_id_of(attribute)
        else:
            return self.convert(argument)
        column, fields = find(given, self.columns, plan_id)
        sql = ".".join([column.sql, *map(q, fields)])
        name = q(fields[-1] if fields else column.name)
        return sql if sql == name else f"{sql} AS {name}"

    def _operator(self, name: str, arguments: list[str]) -> str | None:
        if name in _PREFIXES and len(arguments) == 1:
            return f"({_PREFIXES[name]}{arguments[0]})"
        if name in _OPERATORS and len(arguments) == 2:
            return f"({arguments[0]} {_OPERATORS[name]} {arguments[1]})"
        if name == "nth_value" and len(arguments) == 3:
            nulls = {"true": " IGNORE NULLS", "false": ""}.get(arguments[2])
            if nulls is None:
                raise unsupported("nth_value() with this ignoreNulls")
            return f"nth_value({arguments[0]}, {arguments[1]}){nulls}"
        if name == "in":
            return f"({arguments[0]} IN ({', '.join(arguments[1:])}))"
        if name == "when":
            pairs = zip(arguments[::2], arguments[1::2], strict=False)
            cases = " ".join(f"WHEN {test} THEN {value}" for test, value in pairs)
            other = f" ELSE {arguments[-1]}" if len(arguments) % 2 else ""
            return f"CASE {cases}{other} END"
        return None

    def _call_function(self, call: Any) -> str:
        if call.function_name.lower() in _RANDOM:
            raise unsupported(f"the function {call.function_name}")
        arguments = ", ".join(self.convert(argument) for argument in call.arguments)
        # A name with quotes, as call_function() accepts one with a schema.
        return f"{call.function_name}({arguments})"

    def _named_argument_expression(self, argument: Any) -> str:
        return f"{argument.key} => {self.convert(argument.value)}"

    def _unresolved_extract_value(self, extract: Any) -> str:
        return f"{self.convert(extract.child)}[{self.convert(extract.extraction)}]"

    def _lambda_function(self, function: Any) -> str:
        taken = {
            name.lower() for c in self.columns for name in (c.name, *parts_of(c.sql))
        }
        taken |= {name.lower() for name in self.variables.values()}
        variables = dict(self.variables)
        names = []
        for variable in function.arguments:
            given = name = "_".join(variable.name_parts)
            while name.lower() in taken:  # It would hide the column.
                name += "_"
            taken.add(name.lower())
            variables[given] = name
            names.append(name)
        body = ExpressionConverter(self.columns, variables).convert(function.function)
        left = names[0] if len(names) == 1 else f"({', '.join(names)})"
        return f"{left} -> {body}"

    def _unresolved_named_lambda_variable(self, variable: Any) -> str:
        for size in range(len(variable.name_parts), 0, -1):
            name = "_".join(variable.name_parts[:size])
            if name in self.variables:
                fields = map(q, variable.name_parts[size:])
                return ".".join([self.variables[name], *fields])
        raise unsupported("this lambda")

    def _window(self, window: Any) -> str:
        clauses = []
        if window.partition_spec:
            by = ", ".join(self._key(e) for e in window.partition_spec)
            clauses.append(f"PARTITION BY {by}")
        if window.order_spec:
            clauses.append(f"ORDER BY {self.order(window.order_spec)}")
        if window.HasField("frame_spec"):
            frame = window.frame_spec
            kinds = {1: "ROWS", 2: "RANGE"}
            if frame.frame_type not in kinds:
                raise unsupported("this window")
            bounds = (
                _bound(frame.lower, "PRECEDING"),
                _bound(frame.upper, "FOLLOWING"),
            )
            clauses.append(f"{kinds[frame.frame_type]} BETWEEN {' AND '.join(bounds)}")
        return f"{self.convert(window.window_function)} OVER ({' '.join(clauses)})"

    def _key(self, expression: Any) -> str:
        """Reject constants, which stand for a column's position in some places."""
        text = expression.expression_string.expression
        if expression.WhichOneof("expr_type") == "literal" or _NUMBER.fullmatch(text):
            raise unsupported("grouping or sorting by a constant")
        return self.convert(expression)

    def keys(self, expressions: Any) -> list[str]:
        return [self._key(expression) for expression in expressions]

    def order(self, orders: Any) -> str:
        return ", ".join(self._sort_order(order) for order in orders)

    def _sort_order(self, order: Any) -> str:
        directions = {1: "ASC", 2: "DESC"}
        nulls = {1: "NULLS FIRST", 2: "NULLS LAST"}
        if order.direction not in directions or order.null_ordering not in nulls:
            raise unsupported("this sort order")
        direction = directions[order.direction]
        return f"{self._key(order.child)} {direction} {nulls[order.null_ordering]}"


def plan_id_of(message: Any) -> int | None:
    fields = message.DESCRIPTOR.fields_by_name
    if "plan_id" in fields and message.HasField("plan_id"):
        plan_id: int = message.plan_id
        return plan_id
    return None


def _function(name: str) -> str:
    return name if re.fullmatch(r"[A-Za-z_]\w*", name) else q(name)


def _bound(bound: Any, side: str) -> str:
    kind = bound.WhichOneof("boundary")
    if kind == "unbounded":
        return f"UNBOUNDED {side}"
    if kind == "current_row":
        return "CURRENT ROW"
    if kind != "value" or bound.value.WhichOneof("expr_type") != "literal":
        raise unsupported("this window")
    value = bound.value.literal
    if value.WhichOneof("literal_type") not in ("integer", "long"):
        raise unsupported("this window")
    offset = getattr(value, value.WhichOneof("literal_type"))
    if offset == 0:
        return "CURRENT ROW"
    return f"{abs(offset)} {'PRECEDING' if offset < 0 else 'FOLLOWING'}"
