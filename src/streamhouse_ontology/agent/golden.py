"""Golden queries: Flink SQL an agent should be able to write, checked against the ontology.

A golden query is a JSON object: `sql` (required), `id`, `description`, `expected_columns` (the names of the
SELECT's output columns, in order) and `entity_references` (concepts the ontology must contain). Each is run
through AgentTools.validate_flink_sql; it passes when that reports no errors and the extra checks hold
(in strict mode warnings fail it too).
"""
import json
from pathlib import Path

import sqlglot
from sqlglot import exp
from sqlglot.errors import SqlglotError

from streamhouse_ontology.agent.tools import AgentTools
from streamhouse_ontology.extractors.sql_lineage import DEFAULT_DIALECT, split_statements, strip_confluent_clauses


class GoldenFileError(ValueError):
    """The golden queries file is missing or malformed."""


# Load and validate golden SQL test cases from disk so the test runner can evaluate them.
def load_golden_queries(path: Path | str) -> list[dict]:
    """Read and validate a golden queries file; queries without an id get `query_<n>`."""
    try:
        data = json.loads(Path(path).read_text())
    except OSError as exc:
        raise GoldenFileError(f"cannot read {path}: {exc}") from exc
    except ValueError as exc:
        raise GoldenFileError(f"{path} is not valid JSON: {exc}") from exc
    if not isinstance(data, list):
        raise GoldenFileError(f"{path} must contain a JSON list of queries")
    queries = []
    for n, item in enumerate(data, 1):
        if not isinstance(item, dict):
            raise GoldenFileError(f"query {n} in {path} must be an object")
        if not isinstance(item.get("sql"), str):
            raise GoldenFileError(f"query {n} in {path} needs a string 'sql'")
        queries.append({**item, "id": item.get("id") or f"query_{n}"})
    return queries


# Verify one golden query against ontology validation, referenced entities, and expected output columns.
def check_golden_query(tools: AgentTools, query: dict, strict: bool = False) -> dict:
    """Run one golden query; returns {"id", "description", "passed", "errors", "warnings"}."""
    result = tools.validate_flink_sql(query["sql"])
    errors, warnings = list(result["errors"]), list(result["warnings"])
    for reference in query.get("entity_references", []):
        if tools.store.query_entity(reference) is None:
            errors.append(f"entity '{reference}' is not in the ontology")
    expected = query.get("expected_columns")
    if expected is not None and result["valid"]:
        columns = _output_columns(query["sql"])
        if columns is None or "*" in columns:
            warnings.append("expected_columns cannot be checked because the query has no explicit column list (uses *)")
        elif [c.lower() for c in columns] != [c.lower() for c in expected]:
            errors.append(f"expected columns {expected} but the query returns {columns}")
    return {"id": query.get("id", ""), "description": query.get("description", ""),
            "passed": not errors and not (strict and warnings), "errors": errors, "warnings": warnings}


# Evaluate all golden queries in sequence to report overall ontology and validation coverage.
def run_golden_queries(tools: AgentTools, queries: list[dict], strict: bool = False) -> list[dict]:
    """check_golden_query for each query, in order."""
    return [check_golden_query(tools, q, strict) for q in queries]


# Extract projected column names from the final query so golden checks can verify output schemas.
def _output_columns(sql: str) -> list[str] | None:
    """Output column names of the last SELECT in the script (the SELECT of an INSERT/CREATE ... AS), or None."""
    for text in reversed(split_statements(sql)):
        try:
            statement = sqlglot.parse_one(strip_confluent_clauses(text), read=DEFAULT_DIALECT)
        except SqlglotError:
            continue
        select = statement.expression if isinstance(statement, (exp.Create, exp.Insert)) else statement
        if isinstance(select, exp.Query):
            return select.named_selects
    return None
