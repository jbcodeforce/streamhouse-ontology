"""Grade one generated query in four layers and compare results by meaning.

Layers are reported separately so the report can show where each arm breaks: `parses` (sqlglot Flink
dialect), `ontology` (the parent validator, offline), `executes` (runs as a snapshot query) and `matches`
(same answer as the reference). A syntax failure stops the later layers. A cluster or network failure is
flagged `infra_error` instead: it says nothing about the SQL and must not be charged to an arm.
"""
import datetime
import math
from dataclasses import dataclass, field
from decimal import Decimal

import sqlglot
from sqlglot.errors import SqlglotError

from query_assistant.cases import Case
from query_assistant.snapshot import InfraError, SnapshotError, SnapshotResult
from streamhouse_ontology.agent.validator import validate_flink_sql
from streamhouse_ontology.extractors.sql_lineage import DEFAULT_DIALECT

LAYERS = ("parses", "ontology", "executes", "matches")


class EmptyReferenceError(RuntimeError):
    """The reference query returned no rows, so the case cannot say what a right answer is."""


@dataclass
class ScoredRun:
    case_id: str
    arm: str
    run: int
    sql: str | None
    passed: dict[str, bool] = field(default_factory=lambda: {layer: False for layer in LAYERS})
    first_failure: str | None = None
    error: str | None = None
    infra_error: bool = False


def _normalise(value):
    """Numbers become floats, timestamps ISO strings, text is stripped; so equal answers compare equal."""
    if isinstance(value, bool) or value is None:
        return value
    if isinstance(value, (int, float, Decimal)):
        return float(value)
    if isinstance(value, (datetime.datetime, datetime.date)):
        return value.isoformat()
    return str(value).strip()


def _close(a, b, tolerance: float) -> bool:
    if isinstance(a, float) and isinstance(b, float):
        return math.isclose(a, b, rel_tol=tolerance, abs_tol=tolerance)
    return a == b


def _sort_key(row: tuple) -> tuple:
    return tuple((type(v).__name__, round(v, 2) if isinstance(v, float) else str(v)) for v in row)


def results_match(actual: SnapshotResult, expected: SnapshotResult, compare: str, tolerance: float) -> bool:
    """Same answer: `scalar` means one row with one value within tolerance; `rows` means the same rows in any
    order, ignoring column names. An empty result never matches, not even an empty reference."""
    if not actual.rows or not expected.rows:
        return False
    if compare == "scalar":
        if len(actual.rows) != 1 or len(actual.rows[0]) != 1 or len(expected.rows) != 1:
            return False
        return _close(_normalise(actual.rows[0][0]), _normalise(expected.rows[0][0]), tolerance)
    if len(actual.rows) != len(expected.rows):
        return False
    left = sorted(([_normalise(v) for v in row] for row in actual.rows), key=lambda r: _sort_key(tuple(r)))
    right = sorted(([_normalise(v) for v in row] for row in expected.rows), key=lambda r: _sort_key(tuple(r)))
    return all(len(a) == len(b) and all(_close(x, y, tolerance) for x, y in zip(a, b)) for a, b in zip(left, right))


def reference_result(case: Case, runner) -> SnapshotResult:
    """Run the case's reference SQL once; a case whose reference is empty is unusable."""
    result = runner.run(case.reference_sql)
    if not result.rows:
        raise EmptyReferenceError(f"case '{case.id}': the reference query returned no rows")
    return result


def _parses(sql: str) -> str | None:
    """None when sqlglot parses the text as Flink SQL, otherwise the parser's complaint."""
    try:
        sqlglot.parse(sql, dialect=DEFAULT_DIALECT)
        return None
    except SqlglotError as exc:
        return f"does not parse: {exc}"


def score_sql(sql: str | None, case: Case, arm: str, run: int, ontology, runner, expected: SnapshotResult) -> ScoredRun:
    """Grade the final SQL of one run; `expected` is the reference result computed once per case."""
    scored = ScoredRun(case_id=case.id, arm=arm, run=run, sql=sql)
    if not sql or not sql.strip():
        scored.first_failure, scored.error = "parses", "the answer contained no SQL"
        return scored
    problem = _parses(sql)
    if problem:
        scored.first_failure, scored.error = "parses", problem
        return scored
    scored.passed["parses"] = True

    verdict = validate_flink_sql(sql, ontology)
    # the validator reports unknown tables, columns and joins as warnings ("statement N: ..."); here they
    # are disagreements with the ontology, so they fail the layer. Notes about parser gaps do not.
    findings = list(verdict["errors"]) + [w for w in verdict["warnings"] if w.startswith("statement")]
    scored.passed["ontology"] = not findings
    errors = findings

    try:
        actual = runner.run(sql)
        scored.passed["executes"] = True
        scored.passed["matches"] = results_match(actual, expected, case.compare, case.tolerance)
    except InfraError as exc:
        scored.infra_error, scored.error = True, str(exc)
        return scored
    except SnapshotError as exc:
        errors.append(str(exc))

    scored.first_failure = next((layer for layer in LAYERS if not scored.passed[layer]), None)
    scored.error = "; ".join(errors) or None
    return scored
