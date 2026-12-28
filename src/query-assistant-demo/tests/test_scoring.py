"""Scoring grades one generated query in four layers; results compare by meaning, not by spelling."""
from decimal import Decimal

import pytest

from query_assistant.scoring import EmptyReferenceError, LAYERS, ScoredRun, reference_result, results_match, score_sql
from query_assistant.snapshot import InfraError, SnapshotError, SnapshotRunner
from tests.fakes import FakeRunner, make_case, result, small_ontology

GOOD = "SELECT AVG(amount) FROM transactions"


def score(sql, runner, expected=None, case=None):
    return score_sql(sql, case or make_case(), "ontology", 1, small_ontology(), runner, expected or result((4.0,)))


# --- results_match ---------------------------------------------------------------------------------

def test_results_match_scalar_within_tolerance():
    assert results_match(result((4.004,)), result((4.0,)), "scalar", 0.01)
    assert not results_match(result((4.5,)), result((4.0,)), "scalar", 0.01)


def test_scalar_requires_exactly_one_value():
    assert not results_match(result((4.0, 1), columns=("a", "b")), result((4.0,)), "scalar", 0.01)
    assert not results_match(result((4.0,), (4.0,)), result((4.0,)), "scalar", 0.01)


def test_results_match_ignores_row_order_and_column_names():
    expected = result(("a", 1), ("b", 2), columns=("k", "n"))
    actual = result(("b", 2), ("a", 1), columns=("x", "y"))
    assert results_match(actual, expected, "rows", 0)


def test_rows_with_a_different_value_do_not_match():
    assert not results_match(result(("a", 1), ("b", 3)), result(("a", 1), ("b", 2)), "rows", 0)


def test_decimal_float_and_int_compare_equal():
    assert results_match(result((Decimal("4.00"),)), result((4,)), "scalar", 0.01)
    assert results_match(result((4.0,)), result((Decimal("4"),)), "scalar", 0.01)


def test_empty_never_matches_even_empty():
    assert not results_match(result(), result((1,)), "rows", 0)
    assert not results_match(result(), result(), "rows", 0)


# --- reference_result ------------------------------------------------------------------------------

def test_reference_result_returns_rows():
    case = make_case()
    assert reference_result(case, FakeRunner({case.reference_sql: result((4.0,))})) == result((4.0,))


def test_empty_reference_raises():
    case = make_case()
    with pytest.raises(EmptyReferenceError, match="avg"):
        reference_result(case, FakeRunner({case.reference_sql: result()}))


# --- score_sql -------------------------------------------------------------------------------------

def test_all_layers_pass_for_a_correct_query():
    run = score(GOOD, FakeRunner({GOOD: result((4.0,))}))
    assert isinstance(run, ScoredRun)
    assert run.passed == {layer: True for layer in LAYERS}
    assert run.first_failure is None and not run.infra_error
    assert (run.case_id, run.arm, run.run, run.sql) == ("avg", "ontology", 1, GOOD)


def test_none_sql_fails_at_parses():
    runner = FakeRunner({})
    run = score(None, runner)
    assert run.first_failure == "parses" and run.error and not any(run.passed.values())
    assert runner.sent == []


def test_parse_error_stops_later_layers():
    runner = FakeRunner({})
    run = score("SELEC FROM WHERE", runner)
    assert run.first_failure == "parses" and not any(run.passed.values())
    assert runner.sent == []


def test_ontology_failure_still_runs_execution():
    sql = "SELECT AVG(amount) FROM transaction_events"
    run = score(sql, FakeRunner({sql: result((4.0,))}))
    assert run.first_failure == "ontology"
    assert run.passed == {"parses": True, "ontology": False, "executes": True, "matches": True}


def test_wrong_answer_fails_matches_only():
    run = score(GOOD, FakeRunner({GOOD: result((9.0,))}))
    assert run.first_failure == "matches"
    assert run.passed == {"parses": True, "ontology": True, "executes": True, "matches": False}


def test_cluster_error_fails_executes_and_keeps_message():
    run = score(GOOD, FakeRunner({GOOD: SnapshotError("Column 'x' not found")}))
    assert run.first_failure == "executes" and "Column 'x' not found" in run.error
    assert run.passed["matches"] is False and not run.infra_error


def test_infra_error_is_flagged_and_not_a_layer_failure():
    run = score(GOOD, FakeRunner({GOOD: InfraError("ConnectError: refused")}))
    assert run.infra_error and run.first_failure is None and "refused" in run.error


def test_unsafe_sql_fails_executes_without_sending():
    class Connection:
        sent = []

        def cursor(self):
            raise AssertionError("must not reach the driver")

    sql = "INSERT INTO transactions SELECT * FROM transactions"
    run = score(sql, SnapshotRunner(lambda: Connection()))
    assert run.passed["parses"] and run.first_failure in ("ontology", "executes")
    assert run.passed["executes"] is False and not run.infra_error


def test_unknown_column_fails_the_ontology_layer():
    sql = "SELECT t.bogus FROM transactions t"
    run = score(sql, FakeRunner({sql: result((4.0,))}))
    assert run.passed["ontology"] is False and "bogus" in run.error
