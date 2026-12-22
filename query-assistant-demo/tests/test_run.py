"""run_cases drives every case through every arm K times and scores each final query."""
import pytest
from typer.testing import CliRunner

from query_assistant import run as run_module
from query_assistant.query_assistant import AssistantResult, Attempt
from query_assistant.run import RunResults, app, load_cluster_env, run_cases
from query_assistant.snapshot import InfraError
from streamhouse_ontology.enrichment.llm import LLMError
from tests.fakes import FakeRunner, make_case, result, small_ontology

GOOD = "SELECT AVG(amount) FROM transactions"
BAD = "SELECT 1 FROM transactions"


class FakeAssistant:
    """`ask` answers from a script of SQL strings (or exceptions) and records the questions."""

    def __init__(self, *answers):
        self.answers = list(answers)
        self.questions = []

    def ask(self, question):
        self.questions.append(question)
        answer = self.answers.pop(0)
        if isinstance(answer, Exception):
            raise answer
        return AssistantResult(sql=answer, attempts=[Attempt(sql=answer, error=None)])


def cluster(case=None, **extra):
    case = case or make_case()
    return FakeRunner({case.reference_sql: result((4.0,)), GOOD: result((4.0,)), BAD: result((9.0,)), **extra})


def test_run_cases_runs_k_times_per_arm_and_case():
    case_a, case_b = make_case(id="a", reference_sql="SELECT 4.0"), make_case(id="b", reference_sql="SELECT 4.0")
    assistants = {"none": FakeAssistant(*[GOOD] * 4), "ontology": FakeAssistant(*[GOOD] * 4)}
    out = run_cases([case_a, case_b], ["none", "ontology"], 2, assistants.__getitem__, cluster(case_a), small_ontology())
    assert isinstance(out, RunResults) and out.skipped == {}
    assert [(r.case_id, r.arm, r.run) for r in out.runs] == [
        ("a", "none", 1), ("a", "none", 2), ("a", "ontology", 1), ("a", "ontology", 2),
        ("b", "none", 1), ("b", "none", 2), ("b", "ontology", 1), ("b", "ontology", 2)]
    assert all(r.passed["matches"] for r in out.runs)


def test_the_reference_runs_once_per_case_not_once_per_run():
    case = make_case()
    runner = cluster(case)
    run_cases([case], ["none"], 3, {"none": FakeAssistant(GOOD, GOOD, GOOD)}.__getitem__, runner, small_ontology())
    assert runner.sent.count(case.reference_sql) == 1


def test_the_assistant_gets_the_question_only_never_the_reference_sql():
    case = make_case(question="average?")
    assistant = FakeAssistant(GOOD)
    run_cases([case], ["none"], 1, {"none": assistant}.__getitem__, cluster(case), small_ontology())
    assert assistant.questions == ["average?"]


def test_a_wrong_answer_is_scored_not_skipped():
    case = make_case()
    out = run_cases([case], ["none"], 1, {"none": FakeAssistant(BAD)}.__getitem__, cluster(case), small_ontology())
    assert out.runs[0].first_failure == "matches"


def test_run_cases_skips_a_case_with_an_empty_reference_and_says_so():
    case = make_case(id="ghost")
    runner = FakeRunner({case.reference_sql: result()})
    assistant = FakeAssistant()
    out = run_cases([case], ["none"], 2, {"none": assistant}.__getitem__, runner, small_ontology())
    assert out.runs == [] and "no rows" in out.skipped["ghost"] and assistant.questions == []


def test_a_cluster_failure_on_the_reference_skips_the_case_with_the_reason():
    case = make_case(id="flaky")
    runner = FakeRunner({case.reference_sql: InfraError("ConnectError: refused")})
    out = run_cases([case], ["none"], 1, {"none": FakeAssistant()}.__getitem__, runner, small_ontology())
    assert out.runs == [] and "refused" in out.skipped["flaky"]


@pytest.mark.parametrize("failure", [InfraError("ReadTimeout"), LLMError("LLM call failed: Request timed out.")])
def test_an_infrastructure_failure_during_ask_is_flagged_and_the_run_continues(failure):
    case = make_case()
    out = run_cases([case], ["none"], 2, {"none": FakeAssistant(failure, GOOD)}.__getitem__, cluster(case), small_ontology())
    first, second = out.runs
    assert first.infra_error and first.sql is None and str(failure).split(": ")[-1] in first.error
    assert not second.infra_error and second.passed["matches"]


def test_progress_is_reported_for_every_run():
    case, seen = make_case(), []
    run_cases([case], ["none"], 2, {"none": FakeAssistant(GOOD, BAD)}.__getitem__, cluster(case), small_ontology(),
              progress=seen.append)
    assert [(r.run, r.passed["matches"]) for r in seen] == [(1, True), (2, False)]


# --- environment -----------------------------------------------------------------------------------

def test_cluster_env_file_overrides_the_shell_but_leaves_llm_settings_alone(tmp_path, monkeypatch):
    env_file = tmp_path / "c360.env"
    env_file.write_text("FLINK_ENV_ID=env-from-file\nCLOUD_REGION=us-east-2\nLLM_MODEL=the-c360-model\nLLM_API_KEY=c360-key\nOTHER=x\n")
    monkeypatch.setenv("FLINK_ENV_ID", "env-from-shell")
    monkeypatch.setenv("LLM_MODEL", "my-model")
    monkeypatch.delenv("CLOUD_REGION", raising=False)
    monkeypatch.delenv("OTHER", raising=False)
    load_cluster_env(env_file)
    import os
    assert os.environ["FLINK_ENV_ID"] == "env-from-file" and os.environ["CLOUD_REGION"] == "us-east-2"
    assert os.environ["LLM_MODEL"] == "my-model" and "OTHER" not in os.environ


# --- CLI -------------------------------------------------------------------------------------------

def test_ask_command_prints_the_sql(monkeypatch):
    assistant = FakeAssistant(GOOD)
    monkeypatch.setattr(run_module, "make_assistants", lambda arms, **kw: ({"ontology": assistant}.__getitem__, small_ontology(), cluster()))
    out = CliRunner().invoke(app, ["ask", "average?", "--arm", "ontology"])
    assert out.exit_code == 0, out.output
    assert GOOD in out.output and assistant.questions == ["average?"]


def test_a_missing_embedding_endpoint_stops_the_command_with_a_message(monkeypatch):
    from streamhouse_ontology.embedding.pipeline import EmbeddingConfigError

    for name in run_module.REQUIRED_ENV:
        monkeypatch.setenv(name, "x")

    def no_endpoint(url=None):
        raise EmbeddingConfigError("no embedding endpoint; set EMBEDDING_URL")

    monkeypatch.setattr(run_module, "open_ontology", no_endpoint)
    out = CliRunner().invoke(app, ["ask", "average?", "--arm", "ontology"])
    assert out.exit_code == 1 and "EMBEDDING_URL" in out.output and "Traceback" not in out.output


def test_ask_command_rejects_an_unknown_arm():
    out = CliRunner().invoke(app, ["ask", "average?", "--arm", "magic"])
    assert out.exit_code != 0 and "arm" in out.output.lower()


def test_run_command_writes_the_report(monkeypatch, tmp_path):
    cases = tmp_path / "cases.jsonl"
    case = make_case(reference_sql="SELECT 4.0")
    cases.write_text('{"id": "avg", "question": "average?", "reference_sql": "SELECT 4.0", "expect_tables": ["transactions"], "compare": "scalar"}\n')
    assistants = {"none": FakeAssistant(GOOD), "ontology": FakeAssistant(BAD)}
    monkeypatch.setattr(run_module, "make_assistants", lambda arms, **kw: (assistants.__getitem__, small_ontology(), cluster(case)))
    report = tmp_path / "report.md"
    out = CliRunner().invoke(app, ["run", "--cases", str(cases), "--arms", "none,ontology", "--k", "1", "-o", str(report)])
    assert out.exit_code == 0, out.output
    text = report.read_text()
    assert "1/1 (100%)" in text and "0/1 (0%)" in text and "average?" in text


def test_run_command_rejects_bad_arguments(tmp_path):
    cases = tmp_path / "cases.jsonl"
    cases.write_text("{not json")
    runner = CliRunner()
    assert "line 1" in runner.invoke(app, ["run", "--cases", str(cases)]).output
    assert runner.invoke(app, ["run", "--cases", str(cases), "--arms", "magic"]).exit_code != 0
    assert runner.invoke(app, ["run", "--cases", str(cases), "--k", "0"]).exit_code != 0


# --- run-claude ------------------------------------------------------------------------------------

class UsageAssistant(FakeAssistant):
    def usage(self):
        return {"calls": 1, "tool_calls": 4, "skill_used": 1, "cost_usd": 0.25}


def test_run_claude_command_writes_the_report_with_usage(monkeypatch, tmp_path):
    cases = tmp_path / "cases.jsonl"
    cases.write_text('{"id": "avg", "question": "average?", "reference_sql": "SELECT 4.0", "expect_tables": ["transactions"], "compare": "scalar"}\n')
    seen = {}

    def fake_make(arms, **kw):
        seen.update(kw, arms=arms)
        return {"none": UsageAssistant(GOOD), "ontology": UsageAssistant(GOOD)}.__getitem__, small_ontology(), cluster(make_case(reference_sql="SELECT 4.0"))

    monkeypatch.setattr(run_module, "make_claude_assistants", fake_make)
    report = tmp_path / "report.md"
    out = CliRunner().invoke(app, ["run-claude", "--cases", str(cases), "--arms", "none,ontology", "--k", "1",
                                   "--model", "opus", "-o", str(report)])
    assert out.exit_code == 0, out.output
    text = report.read_text()
    assert "1/1 (100%)" in text and "## Claude usage" in text and "$0.25" in text
    assert seen["model"] == "opus" and seen["arms"] == ["none", "ontology"]


def test_run_claude_command_rejects_an_unknown_arm_and_a_bad_k(tmp_path):
    cases = tmp_path / "cases.jsonl"
    cases.write_text('{"id": "a", "question": "q?", "reference_sql": "SELECT 1", "expect_tables": ["t"], "compare": "scalar"}\n')
    runner = CliRunner()
    assert runner.invoke(app, ["run-claude", "--cases", str(cases), "--arms", "magic"]).exit_code != 0
    assert runner.invoke(app, ["run-claude", "--cases", str(cases), "--k", "0"]).exit_code != 0
