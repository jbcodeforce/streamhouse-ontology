"""Table and join extraction from a SELECT statement, shared by the dbt and Flink SQL extractors.

Pure SQL analysis: table names are returned as written (last name part only), so callers
resolve them to entities.
"""
from dataclasses import dataclass

import re

import sqlglot
from sqlglot import exp
from sqlglot.errors import SqlglotError
from sqlglot.optimizer.scope import traverse_scope
from sqlglot.tokens import TokenType

# Importing the package registers the "flink" dialect (WATERMARK, METADATA, window TVFs).
import streamhouse_ontology.sqlglot_flink  # noqa: F401

DEFAULT_DIALECT = "flink"


# Confluent Cloud SHOW CREATE TABLE emits this; it carries nothing the ontology needs and the dialect cannot parse it.
_DISTRIBUTED = re.compile(
    r"\bDISTRIBUTED\s+(?:BY\s*(?:HASH\s*)?\([^)]*\)\s*)?INTO\s+\d+\s+BUCKETS?\b", re.IGNORECASE
)
# Flink CEP time bound after PATTERN (...): WITHIN INTERVAL '2' HOUR, or '1:30' HOUR TO MINUTE. sqlglot has no rule for it.
_WITHIN = re.compile(r"\bWITHIN\s+INTERVAL\s+'[^']*'\s+\w+(?:\s+TO\s+\w+)?", re.IGNORECASE)


# Remove Confluent-only clauses the dialect cannot parse and the ontology does not need.
def strip_confluent_clauses(sql: str) -> str:
    """Remove clauses the dialect cannot parse and the ontology does not need, before parsing:
    DISTRIBUTED [BY [HASH](cols)] INTO n BUCKETS and the WITHIN INTERVAL of a MATCH_RECOGNIZE pattern."""
    return _WITHIN.sub("", _DISTRIBUTED.sub("", sql))


# Keep parse error messages short by dropping sqlglot's multi-line excerpt.
def _first_line(exc: Exception) -> str:
    """sqlglot messages append a multi-line, ANSI-coloured excerpt of the SQL; keep only the first line."""
    return str(exc).strip().splitlines()[0] if str(exc).strip() else exc.__class__.__name__


class SqlParseError(ValueError):
    """The SQL text could not be parsed."""


@dataclass(frozen=True)
class JoinInfo:
    """An equi-join between two physical tables; key_pairs are (left_column, right_column)."""
    left_table: str
    right_table: str
    key_pairs: tuple[tuple[str, str], ...]
    kind: str  # inner | left | right | full
    temporal: bool = False  # FOR SYSTEM_TIME AS OF on the joined table; needs an event-time attribute


@dataclass
class SqlAnalysis:
    tables: list[str]  # physical tables read by the statement, no duplicates (inner scopes first)
    joins: list[JoinInfo]


# Split a script safely on real semicolons so each statement can be parsed on its own.
def split_statements(sql: str, dialect: str = DEFAULT_DIALECT) -> list[str]:
    """Split a script on top-level semicolons (not those inside strings or comments); blanks are dropped."""
    try:
        tokens = sqlglot.Dialect.get_or_raise(dialect).tokenize(sql)
    except SqlglotError:
        return [sql.strip()] if sql.strip() else []  # unbalanced quote etc.: let the parser report it
    chunks, start = [], 0
    for token in tokens:
        if token.token_type == TokenType.SEMICOLON:
            chunks.append(sql[start:token.start])
            start = token.end + 1
    chunks.append(sql[start:])
    return [c.strip() for c in chunks if c.strip()]


# Entry point that gives the dbt extractor the tables and equi-joins of a model's SQL.
def analyze_sql(sql: str, dialect: str = DEFAULT_DIALECT) -> SqlAnalysis:
    """Return the physical tables and equi-joins of a query; CTEs and subqueries are looked through."""
    try:
        statements = [s for s in sqlglot.parse(strip_confluent_clauses(sql), read=dialect) if s is not None]
    except SqlglotError as exc:
        raise SqlParseError(_first_line(exc)) from exc
    return analyze_expressions(statements)


# Share table and join extraction with callers that already hold parsed statements.
def analyze_expressions(expressions: list[exp.Expression]) -> SqlAnalysis:
    """Like analyze_sql for already-parsed statements (e.g. the SELECT inside a CREATE TABLE AS)."""
    try:
        scopes = [scope for e in expressions for scope in traverse_scope(e)]
    except SqlglotError as exc:
        raise SqlParseError(_first_line(exc)) from exc

    tables: list[str] = []
    joins: list[JoinInfo] = []
    for scope in scopes:
        for source in scope.sources.values():
            if isinstance(source, exp.Table):
                for name in _table_names(source):
                    if name not in tables:
                        tables.append(name)
        for join in scope.expression.args.get("joins") or []:
            joins.extend(_join_infos(join, scope.sources))
    return SqlAnalysis(tables=tables, joins=joins)


# Find the physical tables behind a FROM item, including inputs of windowing table functions.
def _table_names(table: exp.Table) -> list[str]:
    """Names of the physical tables behind a FROM item; a table function like TABLE(TUMBLE(TABLE t, ...))
    holds its input tables in its arguments."""
    if isinstance(table.this, exp.Identifier):
        return [table.name] if table.name else []
    return [t.name for t in table.this.find_all(exp.Table) if t.name]


# Turn a JOIN's equality conditions into join edges between physical left tables and the joined table.
def _join_infos(join: exp.Join, sources: dict) -> list[JoinInfo]:
    """JoinInfos for one JOIN clause: one per physical left table appearing in its equality conditions."""
    right_alias = join.alias_or_name
    right = sources.get(right_alias)
    on = join.args.get("on")
    if not isinstance(right, exp.Table) or on is None:
        return []

    pairs_by_left: dict[str, list[tuple[str, str]]] = {}
    for eq in on.find_all(exp.EQ):
        a, b = eq.left, eq.right
        if not (isinstance(a, exp.Column) and isinstance(b, exp.Column)):
            continue
        if a.table == right_alias and b.table != right_alias:
            a, b = b, a
        if b.table != right_alias or a.table == right_alias:
            continue
        left = sources.get(a.table)
        if isinstance(left, exp.Table):
            pairs_by_left.setdefault(left.name, []).append((a.name, b.name))

    kind = (join.side or "inner").lower()
    temporal = right.args.get("version") is not None
    return [JoinInfo(left, right.name, tuple(pairs), kind, temporal) for left, pairs in pairs_by_left.items()]
