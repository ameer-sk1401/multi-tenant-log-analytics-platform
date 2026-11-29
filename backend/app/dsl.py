"""Log query DSL: parser, ClickHouse SQL compiler, and live-tail evaluator.

Grammar
-------
    expr       := or_expr
    or_expr    := and_expr (OR and_expr)*
    and_expr   := factor (AND factor)*
    factor     := "(" expr ")" | comparison
    comparison := FIELD OP VALUE

Fields: level, service, message, trace_id, ts, fields.<name>
Ops:    :  =  !=  ~  >  <  >=  <=
Values: "quoted strings", 'quoted strings', bare words, ISO-8601 timestamps,
        now(), now()-<n>s|m|h|d   (ts only)

Examples
--------
    level:ERROR
    service:api AND level:ERROR AND message~"timeout"
    level:ERROR OR level:FATAL
    fields.region:us-east AND ts > now()-1h

Safety: field names and operators come from an allowlist; every user value
is sent as a ClickHouse bound parameter ({name:Type}), never interpolated
into SQL text. Relative-time integers are regex-validated digits only.
"""
from __future__ import annotations

import re
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import Any, Optional, Union

LEVELS = {"DEBUG", "INFO", "WARN", "ERROR", "FATAL"}
STRING_FIELDS = {"level", "service", "message", "trace_id"}
MAX_VALUE_LEN = 500


class DSLError(ValueError):
    pass


@dataclass
class Comparison:
    field: str
    op: str
    value: str


@dataclass
class And:
    left: "Node"
    right: "Node"


@dataclass
class Or:
    left: "Node"
    right: "Node"


Node = Union[Comparison, And, Or]

# --------------------------------------------------------------------------
# Tokenizer
# --------------------------------------------------------------------------

_TOKEN_RE = re.compile(
    r"""
    (?P<ws>\s+)
  | (?P<relts>now\(\)(?:-\d+[smhd])?)
  | (?P<isotime>\d{4}-\d{2}-\d{2}(?:T\d{2}:\d{2}(?::\d{2}(?:\.\d+)?)?(?:Z|[+-]\d{2}:?\d{2})?)?)
  | (?P<lparen>\()
  | (?P<rparen>\))
  | (?P<op>!=|>=|<=|:|=|~|>|<)
  | (?P<quoted>"(?:[^"\\]|\\.)*"|'(?:[^'\\]|\\.)*')
  | (?P<word>[^\s():=~<>!]+)
    """,
    re.VERBOSE,
)


@dataclass
class Token:
    kind: str
    text: str


def _tokenize(text: str) -> list[Token]:
    tokens: list[Token] = []
    pos = 0
    while pos < len(text):
        m = _TOKEN_RE.match(text, pos)
        if not m:
            raise DSLError(f"Unexpected character at position {pos}: {text[pos]!r}")
        pos = m.end()
        kind = m.lastgroup
        if kind == "ws":
            continue
        if kind in ("relts", "isotime"):
            kind = "word"
        tokens.append(Token(kind, m.group()))
    return tokens


def _unquote(text: str) -> str:
    if len(text) >= 2 and text[0] in "\"'" and text[-1] == text[0]:
        body = text[1:-1]
        return body.replace("\\" + text[0], text[0]).replace("\\\\", "\\")
    return text


# --------------------------------------------------------------------------
# Parser (recursive descent)
# --------------------------------------------------------------------------

class _Parser:
    def __init__(self, tokens: list[Token]):
        self.tokens = tokens
        self.i = 0

    def peek(self) -> Optional[Token]:
        return self.tokens[self.i] if self.i < len(self.tokens) else None

    def next(self) -> Token:
        tok = self.peek()
        if tok is None:
            raise DSLError("Unexpected end of query")
        self.i += 1
        return tok

    def parse(self) -> Node:
        node = self.parse_or()
        if self.peek() is not None:
            raise DSLError(f"Unexpected token: {self.peek().text!r}")
        return node

    def parse_or(self) -> Node:
        node = self.parse_and()
        while (tok := self.peek()) and tok.kind == "word" and tok.text.upper() == "OR":
            self.next()
            node = Or(node, self.parse_and())
        return node

    def parse_and(self) -> Node:
        node = self.parse_factor()
        while (tok := self.peek()) and tok.kind == "word" and tok.text.upper() == "AND":
            self.next()
            node = And(node, self.parse_factor())
        return node

    def parse_factor(self) -> Node:
        tok = self.peek()
        if tok is None:
            raise DSLError("Unexpected end of query")
        if tok.kind == "lparen":
            self.next()
            node = self.parse_or()
            closing = self.next()
            if closing.kind != "rparen":
                raise DSLError("Expected closing parenthesis")
            return node
        return self.parse_comparison()

    def parse_comparison(self) -> Comparison:
        field_tok = self.next()
        if field_tok.kind != "word":
            raise DSLError(f"Expected a field name, got {field_tok.text!r}")
        field = field_tok.text
        op_tok = self.next()
        if op_tok.kind != "op":
            raise DSLError(f"Expected an operator after {field!r}, got {op_tok.text!r}")
        value_tok = self.next()
        if value_tok.kind not in ("word", "quoted"):
            raise DSLError(f"Expected a value after {field}{op_tok.text}")
        value = _unquote(value_tok.text)
        _validate(field, op_tok.text, value)
        return Comparison(field=field, op=op_tok.text, value=value)


def _validate(field: str, op: str, value: str) -> None:
    if len(value) > MAX_VALUE_LEN:
        raise DSLError("Value is too long")
    if field in STRING_FIELDS:
        if op not in (":", "=", "!=", "~"):
            raise DSLError(f"Operator {op!r} is not allowed for field {field!r}")
        if field == "level" and op in (":", "=", "!=") and value.upper() not in LEVELS:
            raise DSLError(f"Invalid level {value!r}; expected one of {sorted(LEVELS)}")
    elif field == "ts":
        if op not in (">", "<", ">=", "<=", "=", ":"):
            raise DSLError(f"Operator {op!r} is not allowed for field 'ts'")
        _parse_ts_value(value)  # raises DSLError when invalid
    elif field.startswith("fields."):
        name = field[len("fields."):]
        if not re.fullmatch(r"[A-Za-z0-9_]+", name):
            raise DSLError(f"Invalid fields key: {name!r}")
        if op not in (":", "=", "!=", "~"):
            raise DSLError(f"Operator {op!r} is not allowed for field {field!r}")
    else:
        raise DSLError(
            f"Unknown field {field!r}; allowed: level, service, message, trace_id, ts, fields.<name>"
        )


_REL_TS_RE = re.compile(r"^now\(\)(?:-(\d+)([smhd]))?$")


def _parse_ts_value(value: str) -> tuple[str, Any]:
    """Return ('relative', (amount, unit)) or ('absolute', datetime)."""
    m = _REL_TS_RE.match(value.strip())
    if m:
        if m.group(1) is None:
            return ("relative", (0, "s"))
        return ("relative", (int(m.group(1)), m.group(2)))
    try:
        dt = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError:
        raise DSLError(f"Invalid ts value {value!r}; use ISO-8601 or now()-1h")
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return ("absolute", dt)


def parse_dsl(text: str) -> Optional[Node]:
    """Parse DSL text. Empty text returns None (match all in range)."""
    if text is None or not text.strip():
        return None
    return _Parser(_tokenize(text)).parse()


# --------------------------------------------------------------------------
# Compiler: AST -> parameterized ClickHouse SQL
# --------------------------------------------------------------------------

def _escape_like(value: str) -> str:
    return value.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_")


class _Compiler:
    def __init__(self):
        self.params: dict[str, Any] = {}
        self.counter = 0

    def param(self, value: Any, ch_type: str) -> str:
        name = f"p{self.counter}"
        self.counter += 1
        self.params[name] = value
        return "{" + f"{name}:{ch_type}" + "}"

    def compile(self, node: Node) -> str:
        if isinstance(node, And):
            return f"({self.compile(node.left)} AND {self.compile(node.right)})"
        if isinstance(node, Or):
            return f"({self.compile(node.left)} OR {self.compile(node.right)})"
        return self.comparison(node)

    def comparison(self, node: Comparison) -> str:
        field, op, value = node.field, node.op, node.value
        if field == "ts":
            kind, parsed = _parse_ts_value(value)
            sql_op = "=" if op == ":" else op
            if kind == "relative":
                amount, unit = parsed
                unit_sql = {"s": "SECOND", "m": "MINUTE", "h": "HOUR", "d": "DAY"}[unit]
                return f"ts {sql_op} now() - INTERVAL {amount} {unit_sql}"
            return f"ts {sql_op} {self.param(parsed, 'DateTime64(3)')}"

        if field.startswith("fields."):
            key = field[len("fields."):]
            column = f"fields[{self.param(key, 'String')}]"
        else:
            column = field

        if field == "level" and op in (":", "=", "!="):
            value = value.upper()

        if op in (":", "="):
            if field == "message":
                pattern = "%" + _escape_like(value) + "%"
                return f"{column} ILIKE {self.param(pattern, 'String')}"
            return f"{column} = {self.param(value, 'String')}"
        if op == "!=":
            return f"{column} != {self.param(value, 'String')}"
        if op == "~":
            pattern = "%" + _escape_like(value) + "%"
            return f"{column} ILIKE {self.param(pattern, 'String')}"
        raise DSLError(f"Unsupported operator {op!r}")


def _base_where(tenant_id: str, start: datetime, end: datetime, compiler: _Compiler) -> str:
    return (
        f"tenant_id = {compiler.param(str(tenant_id), 'UUID')}"
        f" AND ts >= {compiler.param(start, 'DateTime64(3)')}"
        f" AND ts < {compiler.param(end, 'DateTime64(3)')}"
    )


def compile_query(
    node: Optional[Node], tenant_id: str, start: datetime, end: datetime, limit: int
) -> tuple[str, dict[str, Any]]:
    compiler = _Compiler()
    where = _base_where(tenant_id, start, end, compiler)
    if node is not None:
        where += f" AND {compiler.compile(node)}"
    limit = max(1, min(int(limit), 1000))
    sql = (
        "SELECT tenant_id, ts, level, service, message, fields, trace_id, event_id"
        f" FROM logs WHERE {where} ORDER BY ts DESC LIMIT {compiler.param(limit, 'UInt32')}"
    )
    return sql, compiler.params


def compile_count(
    node: Optional[Node], tenant_id: str, start: datetime, end: datetime
) -> tuple[str, dict[str, Any]]:
    compiler = _Compiler()
    where = _base_where(tenant_id, start, end, compiler)
    if node is not None:
        where += f" AND {compiler.compile(node)}"
    return f"SELECT count() FROM logs WHERE {where}", compiler.params


# --------------------------------------------------------------------------
# Evaluator: AST -> bool for one live-tail event
# --------------------------------------------------------------------------

def evaluate(node: Optional[Node], event: dict[str, Any]) -> bool:
    if node is None:
        return True
    if isinstance(node, And):
        return evaluate(node.left, event) and evaluate(node.right, event)
    if isinstance(node, Or):
        return evaluate(node.left, event) or evaluate(node.right, event)
    return _evaluate_comparison(node, event)


def _evaluate_comparison(node: Comparison, event: dict[str, Any]) -> bool:
    field, op, value = node.field, node.op, node.value
    if field == "ts":
        ts = event.get("ts")
        if isinstance(ts, str):
            try:
                ts = datetime.fromisoformat(ts.replace("Z", "+00:00"))
            except ValueError:
                return False
        if not isinstance(ts, datetime):
            return False
        kind, parsed = _parse_ts_value(value)
        if kind == "relative":
            amount, unit = parsed
            delta = {"s": timedelta(seconds=amount), "m": timedelta(minutes=amount),
                     "h": timedelta(hours=amount), "d": timedelta(days=amount)}[unit]
            target = datetime.now(timezone.utc) - delta
        else:
            target = parsed
        if ts.tzinfo is None:
            ts = ts.replace(tzinfo=timezone.utc)
        return {">": ts > target, "<": ts < target, ">=": ts >= target,
                "<=": ts <= target, "=": ts == target, ":": ts == target}[op]

    if field.startswith("fields."):
        actual = str((event.get("fields") or {}).get(field[len("fields."):], ""))
    else:
        actual = str(event.get(field, ""))
    if field == "level":
        actual, value = actual.upper(), value.upper()
    if op in (":", "="):
        if field == "message":
            return value.lower() in actual.lower()
        return actual == value
    if op == "!=":
        return actual != value
    if op == "~":
        return value.lower() in actual.lower()
    return False
