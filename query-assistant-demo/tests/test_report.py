"""The report must show counts, where each arm broke and why, never a secret, and keep outages out of the rates."""
from query_assistant.report import render_report, summarize
from query_assistant.scoring import LAYERS, ScoredRun
from tests.fakes import make_case


def run(case_id, arm, n, passed=(), *, sql="SELECT 1", error=None, infra=False):
    flags = {layer: layer in passed for layer in LAYERS}
    first = None if infra else next((layer for layer in LAYERS if not flags[layer]), None)
    return ScoredRun(case_id=case_id, arm=arm, run=n, sql=sql, passed=flags, first_failure=first, error=error, infra_error=infra)


ALL = LAYERS
RUNS = [
    run("avg", "none", 1, ("parses",), error="Table 'transactions' does not exist"),
    run("avg", "none", 2, ("parses", "ontology"), error="Table 'tx' does not exist"),
    run("avg", "ontology", 1, ALL),
    run("avg", "ontology", 2, ALL),
    run("avg", "ontology", 3, ("parses", "ontology", "executes"), sql="SELECT 9"),
    run("avg", "ontology", 4, (), sql=None, error="Request timed out", infra=True),
]


def test_summarize_counts_per_layer_and_excludes_infra_errors():
    summary = summarize(RUNS)
    assert summary["none"] == {"parses": (2, 2), "ontology": (1, 2), "executes": (0, 2), "matches": (0, 2)}
    assert summary["ontology"] == {"parses": (3, 3), "ontology": (3, 3), "executes": (3, 3), "matches": (2, 3)}


def test_an_arm_with_only_infra_errors_has_no_totals():
    assert summarize([run("avg", "none", 1, infra=True, sql=None)])["none"] == {layer: (0, 0) for layer in LAYERS}


def test_render_report_shows_counts_and_percentages():
    text = render_report(RUNS, [make_case()])
    assert "2/3 (67%)" in text  # ontology arm, matches
    assert "0/2 (0%)" in text  # none arm, executes


def test_the_report_counts_infra_errors_separately():
    text = render_report(RUNS, [make_case()])
    assert "infrastructure errors" in text.lower() and "ontology: 1" in text


def test_report_lists_first_failing_layer_error_and_sql_per_case_and_arm():
    text = render_report(RUNS, [make_case(question="What is the average?")])
    assert "What is the average?" in text
    assert "executes" in text and "Table 'transactions' does not exist" in text
    assert "SELECT 9" in text  # the ontology arm's failing run shows its SQL


def test_report_lists_skipped_cases_with_the_reason():
    text = render_report(RUNS, [make_case()], skipped={"ghost": "the reference query returned no rows"})
    assert "ghost" in text and "the reference query returned no rows" in text


def test_report_contains_no_secret_values(monkeypatch):
    monkeypatch.setenv("FLINK_API_SECRET", "s3cr3t-value-123")
    leaky = [run("avg", "none", 1, ("parses",), error="auth failed for s3cr3t-value-123", sql="SELECT 's3cr3t-value-123'")]
    assert "s3cr3t-value-123" not in render_report(leaky, [make_case()])


def test_render_usage_lists_calls_tool_calls_skill_use_and_cost_per_arm():
    from query_assistant.report import render_usage
    text = render_usage({"none": {"calls": 3, "tool_calls": 0, "skill_used": 0, "cost_usd": 0.0301},
                         "ontology": {"calls": 4, "tool_calls": 12, "skill_used": 3, "cost_usd": 0.5}})
    assert "| none | 3 | 0 | 0 | $0.03 |" in text and "| ontology | 4 | 12 | 3 | $0.50 |" in text
    assert text.startswith("## Claude usage")
