"""Validate Flink SQL: syntax offline, meaning against the ontology, optionally against a cluster.

Result: {"valid": bool, "errors": [str], "warnings": [str], "checked": {"syntax", "ontology", "cluster"}}.
Syntax errors, temporal joins on tables without event time (or a right side without primary key) and
cluster errors make the SQL invalid. Unknown tables or columns and joins that differ from the ontology
are warnings, since the SQL may be right and the ontology incomplete.

The cluster check is a hook, `explain(sql) -> list[str]` of error messages; if it raises, the result
degrades to the offline one with a warning.
"""
from collections.abc import Callable

import re

import sqlglot
from sqlglot import exp
from sqlglot.errors import SqlglotError
from sqlglot.optimizer.scope import traverse_scope

from streamhouse_ontology.extractors.flink_sql_extractor import FlinkSqlExtractor
from streamhouse_ontology.extractors.sql_lineage import (
    DEFAULT_DIALECT,
    SqlParseError,
    analyze_expressions,
    split_statements,
    strip_confluent_clauses,
)
from streamhouse_ontology.ontology.layers import base_name, layer_of, layer_rank, physical_name
from streamhouse_ontology.ontology.models import FlinkMetadata, Ontology

# Statements the offline parser may not model but that are ordinary Flink SQL: no warning for these.
_QUIET_COMMANDS = {"SET", "RESET", "SHOW", "DESCRIBE", "DESC", "USE", "EXPLAIN", "ADD", "LOAD", "UNLOAD"}


# Run offline parse, ontology checks, and optional cluster explain to validate Flink SQL before execution.
def validate_flink_sql(
    sql: str, ontology: Ontology | None = None, explain: Callable[[str], list[str]] | None = None
) -> dict:
    """Validate a Flink SQL script (one or more statements); see the module docstring for the result."""
    errors: list[str] = []
    warnings: list[str] = []
    texts = split_statements(sql)
    if not texts:
        return _result(["no SQL statements found"], [], ontology is not None, False)

    statements: list[tuple[int, exp.Expression]] = []
    for n, text in enumerate(texts, 1):
        statement = _parse(n, text, errors, warnings)
        if statement is not None:
            statements.append((n, statement))

    if errors:
        warnings.append("the offline parser does not cover all Flink SQL (process table "
                        "functions, CREATE TABLE ... LIKE): a syntax error may be a parser gap, confirm on a cluster")

    if ontology is not None and statements:
        _check_against_ontology(statements, sql, ontology, errors, warnings)

    cluster_checked = False
    if explain is not None and not errors:
        try:
            errors.extend(explain(sql))
            cluster_checked = True
        except Exception as exc:  # any transport failure: fall back to the offline result
            warnings.append(f"cluster validation unavailable ({exc}); result is parse-only")
    return _result(errors, warnings, ontology is not None, cluster_checked)


# Build the standard validation response payload summarizing pass status, diagnostics, and check stages.
def _result(errors: list[str], warnings: list[str], ontology_checked: bool, cluster_checked: bool) -> dict:
    return {"valid": not errors, "errors": errors, "warnings": warnings,
            "checked": {"syntax": True, "ontology": ontology_checked, "cluster": cluster_checked}}


# Parse one Flink statement into a sqlglot AST while translating parser errors or unsupported commands.
def _parse(n: int, text: str, errors: list[str], warnings: list[str]) -> exp.Expression | None:
    try:
        statement = sqlglot.parse_one(strip_confluent_clauses(text), read=DEFAULT_DIALECT)
    except SqlglotError as exc:
        first = (getattr(exc, "errors", None) or [{}])[0]
        where = f" at line {first['line']}, column {first['col']}" if first.get("line") else ""
        message = re.sub(r"<Token token_type: [^,]*, text: ([^,]*),[^>]*>", r"\1",
                         first.get("description") or str(exc).splitlines()[0])
        errors.append(f"statement {n}: syntax error{where}: {message}")
        return None
    if isinstance(statement, exp.Command):
        if statement.name.upper() not in _QUIET_COMMANDS:
            warnings.append(f"statement {n}: syntax not understood by the offline parser; not checked")
        return None
    return statement


class _Known:
    """What the ontology (and tables created by the script itself) say about names, columns and joins.

    Tables are known by the name the cluster uses (a dbt source's identifier such as `cdc.public.transactions`),
    not by the ontology's own name for them. `renamed` maps an ontology name that is not a cluster name to the
    tables with that business meaning, `better` a table to the more curated table (gold over staging over raw)
    that holds the same data."""

    # Index ontology tables, columns, joins, layer preferences, and script-defined tables for fast lookup.
    def __init__(self, ontology: Ontology, defined: set[str], script_metadata: dict[str, FlinkMetadata]):
        by_id = {e.id: e for e in ontology.entities}
        tables = [e for e in ontology.entities if e.type == "EntityType"]
        physical = {e.id: physical_name(e, ontology.flink_metadata.get(e.id)) for e in tables}
        self.defined = defined
        self.tables = {name.lower() for name in physical.values()}
        self.columns: dict[str, set[str]] = {}
        self.joins: dict[tuple[str, str], list[frozenset]] = {}
        for r in ontology.relationships:
            source, target = by_id.get(r.source_entity_id), by_id.get(r.target_entity_id)
            if source is None or target is None:
                continue
            if r.type == "has_field" and source.id in physical:
                self.columns.setdefault(physical[source.id].lower(), set()).add(target.name.lower())
            elif r.type == "joins_to" and source.id in physical and target.id in physical:
                pairs = [(left.lower(), right.lower()) for left, right in r.metadata.get("keys", [])]
                a, b = physical[source.id].lower(), physical[target.id].lower()
                self.joins.setdefault((a, b), []).append(frozenset(pairs))
                self.joins.setdefault((b, a), []).append(frozenset((right, left) for left, right in pairs))
        self.metadata = {physical[i].lower(): m for i, m in ontology.flink_metadata.items() if i in physical}
        self.metadata.update(script_metadata)
        self.layer = {physical[t.id].lower(): layer_of(t) for t in tables}
        self.renamed: dict[str, list[tuple[str, str | None]]] = {}
        self.better: dict[str, tuple[str, str | None]] = {}
        for t in tables:
            siblings = sorted((o for o in tables if o.id != t.id and base_name(o.name) == base_name(t.name)),
                              key=lambda o: (-layer_rank(layer_of(o)), o.id))
            if physical[t.id].lower() != t.name.lower():
                self.renamed[t.name.lower()] = [(physical[o.id], layer_of(o)) for o in [t] + siblings]
            if siblings and layer_rank(layer_of(siblings[0])) > layer_rank(layer_of(t)):
                self.better[physical[t.id].lower()] = (physical[siblings[0].id], layer_of(siblings[0]))
        for t in tables:  # an ontology name that is also another table's cluster name is just that table
            self.renamed.pop(physical[t.id].lower(), None)

    # Check whether a table exists in the ontology or is defined earlier in the validated script.
    def knows(self, table: str) -> bool:
        return table in self.tables or table in self.defined


# Audit parsed queries against ontology tables, curated alternatives, join keys, and column references.
def _check_against_ontology(statements, sql: str, ontology: Ontology, errors: list[str], warnings: list[str]) -> None:
    defined = {name.lower() for _, s in statements if (name := _target(s))}
    script_entities, _, script_metadata = FlinkSqlExtractor().extract(sql)
    names = {e.id: e.name.lower() for e in script_entities}
    known = _Known(ontology, defined, {names[i]: m for i, m in script_metadata.items() if i in names})

    for n, statement in statements:
        select = statement.expression if isinstance(statement, (exp.Create, exp.Insert)) else statement
        if select is None or not isinstance(select, exp.Query):
            continue
        try:
            analysis = analyze_expressions([select])
        except SqlParseError as exc:
            warnings.append(f"statement {n}: could not analyse the query against the ontology ({exc})")
            continue
        for table in analysis.tables:
            name = table.lower()
            if known.knows(name):
                if name in known.better and name not in known.defined:
                    better, layer = known.better[name]
                    label = {"bronze": "raw", "silver": "staging"}.get(known.layer.get(name), "less curated")
                    warnings.append(f"statement {n}: table '{table}' is {label} data; '{better}' ({layer}) holds the "
                                    f"same data in curated form, prefer it for business questions")
            elif name in known.renamed:
                options = ", ".join(f"'{n_}' ({layer})" if layer else f"'{n_}'" for n_, layer in known.renamed[name])
                warnings.append(f"statement {n}: '{table}' is not a table name on the cluster; "
                                f"the tables with this meaning are {options}")
            else:
                warnings.append(f"statement {n}: table '{table}' is not in the ontology")
        for join in analysis.joins:
            _check_join(n, join, known, errors, warnings)
        _check_columns(n, select, known, warnings)


# Extract the table name created by a CREATE statement so later statements in the script recognize it.
def _target(statement: exp.Expression) -> str | None:
    """The table a CREATE defines (an INSERT writes to an existing table, so it defines nothing)."""
    if not isinstance(statement, exp.Create):
        return None
    node = statement.this
    node = node.this if isinstance(node, exp.Schema) else node
    return node.name if isinstance(node, exp.Table) and node.name else None


# Enforce temporal join prerequisites as errors and flag unknown or mismatched join keys as warnings.
def _check_join(n: int, join, known: _Known, errors: list[str], warnings: list[str]) -> None:
    left, right = join.left_table.lower(), join.right_table.lower()
    if join.temporal:
        for side, table in (("left", join.left_table), ("right", join.right_table)):
            if known.knows(table.lower()):
                m = known.metadata.get(table.lower())
                if m is None or not m.event_time_column:
                    errors.append(f"statement {n}: temporal join {join.left_table} -> {join.right_table}: "
                                  f"{side} table '{table}' has no event time")
        m = known.metadata.get(right)
        if known.knows(right) and (m is None or not m.primary_key):
            errors.append(f"statement {n}: temporal join {join.left_table} -> {join.right_table}: "
                          f"right table '{join.right_table}' has no primary key")
    if left in known.tables and right in known.tables and not ({left, right} & known.defined):
        keys = frozenset((a.lower(), b.lower()) for a, b in join.key_pairs)
        expected = known.joins.get((left, right), [])
        if not expected:
            warnings.append(f"statement {n}: join between '{join.left_table}' and '{join.right_table}' "
                            f"is not known in the ontology")
        elif keys not in expected:
            wanted = " or ".join(" AND ".join(f"{left}.{a} = {right}.{b}" for a, b in sorted(k)) for k in expected)
            used = " AND ".join(f"{left}.{a} = {right}.{b}" for a, b in sorted(keys))
            warnings.append(f"statement {n}: join {left} -> {right} uses {used} but the ontology knows {wanted}")


# Traverse query scopes to warn when qualified column references do not exist on known ontology tables.
def _check_columns(n: int, select: exp.Expression, known: _Known, warnings: list[str]) -> None:
    """Warn about alias.column references to a known table that does not have that column."""
    try:
        scopes = traverse_scope(select)
    except SqlglotError:
        return
    reported: set[tuple[str, str]] = set()
    for scope in scopes:
        for column in scope.columns:
            source = scope.sources.get(column.table) if column.table else None
            if not isinstance(source, exp.Table) or isinstance(column.this, exp.Star):
                continue
            table = source.name.lower()
            if table in known.defined or table not in known.columns:
                continue
            if column.name.lower() not in known.columns[table] and (table, column.name.lower()) not in reported:
                reported.add((table, column.name.lower()))
                warnings.append(f"statement {n}: column '{column.name}' not found in table '{source.name}'")
