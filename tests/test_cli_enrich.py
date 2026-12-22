import json

import psycopg
import pytest
from typer.testing import CliRunner

from streamhouse_ontology.cli.enrich import app
from streamhouse_ontology.enrichment.llm import LLMOutputError
from streamhouse_ontology.enrichment.models import JoinProposals, MetricProposals
from streamhouse_ontology.storage.queries import StorageLayer
from tests.fakes import FakeLLM

runner = CliRunner()

JOIN = {"source_table": "islands", "target_table": "customers", "confidence": 0.8, "reasoning": "islands look like customers",
        "keys": [{"source_column": "x", "target_column": "customer_id"}]}


def metric(name, confidence=0.9):
    return {"name": name, "description": "d", "definition": "SUM(amount)", "dimensions": ["customer_id"],
            "reasoning": "adds up", "confidence": confidence}


@pytest.fixture(autouse=True)
def clean_environment(monkeypatch, tmp_path):
    for var in ("DATABASE_URL", "LLM_URL", "LLM_MODEL", "LLM_API_KEY", "OPENAI_API_KEY", "LLM_TIMEOUT"):
        monkeypatch.delenv(var, raising=False)
    monkeypatch.chdir(tmp_path)  # no .env file


@pytest.fixture
def model(mocker):
    """Patch the LLM factory; `model.script` maps a response schema to scripted answers for the next run."""
    state = mocker.Mock()
    state.script = {JoinProposals: [{"joins": [JOIN]}]}
    state.factory = mocker.patch("streamhouse_ontology.cli.enrich.make_llm",
                                 side_effect=lambda config: FakeLLM({k: list(v) for k, v in state.script.items()}))
    return state


ENV = {"LLM_URL": "http://llm/v1", "LLM_MODEL": "test-model"}


def enrich(url, *args, input=None, env=ENV):
    return runner.invoke(app, ["--db-url", url, *args], input=input, env=env)


def stored(url):
    conn = psycopg.connect(url, autocommit=True)
    try:
        return StorageLayer(conn).query_enrichments()
    finally:
        conn.close()


# --- dry run ------------------------------------------------------------------------------

def test_dry_run_prints_the_suggestions_without_asking_or_storing(populated_url, model):
    result = enrich(populated_url, "--only", "joins", "--dry-run")
    assert result.exit_code == 0, result.output
    assert "islands -> customers" in result.output and "islands.x = customers.customer_id" in result.output
    assert "0.80" in result.output and "islands look like customers" in result.output
    assert stored(populated_url) == []


def test_dry_run_json(populated_url, model):
    result = enrich(populated_url, "--only", "joins", "--dry-run", "--json")
    assert result.exit_code == 0, result.output
    data = json.loads(result.stdout)
    (join,) = data["suggestions"]["joins"]
    assert (join["type"], join["entity"], join["detail"]["target"]) == ("join", "islands", "customers")
    assert data["warnings"] == []


# --- interactive review -------------------------------------------------------------------

def test_approving_stores_the_suggestion_as_human_approved(populated_url, model):
    result = enrich(populated_url, "--only", "joins", input="y\n")
    assert result.exit_code == 0, result.output
    assert "approved 1 of 1" in result.output
    (s,) = stored(populated_url)
    assert (s.type, s.entity, s.entity_id, s.detail["keys"]) == ("join", "islands", "flink:islands", [["x", "customer_id"]])
    conn = psycopg.connect(populated_url, autocommit=True)
    assert conn.execute("SELECT human_approved, approved_at IS NOT NULL FROM enrichment_metadata").fetchone() == (True, True)
    conn.close()


def test_rejecting_stores_nothing(populated_url, model):
    result = enrich(populated_url, "--only", "joins", input="n\n")
    assert result.exit_code == 0 and "approved 0 of 1" in result.output
    assert stored(populated_url) == []


def test_an_edited_suggestion_is_stored_as_edited(populated_url, model):
    result = enrich(populated_url, "--only", "joins", input="e\nx=email\n")
    assert result.exit_code == 0, result.output
    (s,) = stored(populated_url)
    assert s.detail["keys"] == [["x", "email"]] and s.detail["edited"] is True


def test_what_was_already_approved_is_not_asked_again(populated_url, model):
    enrich(populated_url, "--only", "joins", input="y\n")
    again = enrich(populated_url, "--only", "joins")  # no input: it must not prompt
    assert again.exit_code == 0 and "nothing to review" in again.output
    assert len(stored(populated_url)) == 1


def test_rejected_suggestions_come_back_on_the_next_run(populated_url, model):
    enrich(populated_url, "--only", "joins", input="n\n")
    again = enrich(populated_url, "--only", "joins", input="y\n")
    assert "approved 1 of 1" in again.output


def test_stopping_with_end_of_input_keeps_the_approvals_so_far(populated_url, model):
    model.script = {MetricProposals: [{"metrics": []}, {"metrics": []}, {"metrics": [metric("a"), metric("b", 0.5)]}]}
    result = enrich(populated_url, "--only", "metrics", input="y\n")  # the second question hits end of input
    assert result.exit_code == 0, result.output
    assert [s.detail["name"] for s in stored(populated_url)] == ["a"]
    assert "approved 1 of 2" in result.output


def test_only_asks_the_chosen_categories(populated_url, model, mocker):
    spy = mocker.patch("streamhouse_ontology.cli.enrich.EnrichmentOrchestrator.draft_enrichments", return_value={})
    enrich(populated_url, "--only", "joins", "--only", "metrics", "--dry-run")
    assert spy.call_args.kwargs["only"] == {"joins", "metrics"}


def test_min_confidence_filters_what_is_shown(populated_url, model):
    result = enrich(populated_url, "--only", "joins", "--min-confidence", "0.9", "--dry-run")
    assert result.exit_code == 0 and "join: islands" not in result.output and "joins (" not in result.output
    assert "nothing to review" in result.output and "below the minimum" in result.output


def test_warnings_are_shown_and_do_not_fail_the_run(populated_url, model):
    model.script = {JoinProposals: [LLMOutputError("garbled")]}
    result = enrich(populated_url, "--only", "joins", "--dry-run")
    assert result.exit_code == 0 and "warnings: 1" in result.output and "garbled" in result.output


def test_the_model_and_endpoint_can_be_overridden_on_the_command_line(populated_url, model):
    enrich(populated_url, "--only", "joins", "--dry-run", "--model", "other-model", "--llm-url", "http://other/v1")
    config = model.factory.call_args.args[0]
    assert (config.model, config.url) == ("other-model", "http://other/v1")


# --- configuration and errors -------------------------------------------------------------

def test_missing_llm_configuration_fails_cleanly_before_asking_anything(populated_url, model):
    result = enrich(populated_url, "--dry-run", env={})
    assert result.exit_code == 1 and "LLM_URL" in result.output and "Traceback" not in result.output
    model.factory.assert_not_called()


def test_unknown_category_is_rejected(populated_url, model):
    result = enrich(populated_url, "--only", "jokes", "--dry-run")
    assert result.exit_code == 1 and "joins, synonyms, metrics" in result.output


def test_an_empty_ontology_database_is_reported(db_url, model):
    result = enrich(db_url, "--dry-run")
    assert result.exit_code == 1 and "streamhouse-build" in result.output


def test_missing_and_unreachable_databases_fail_cleanly(model):
    result = runner.invoke(app, ["--dry-run"], env=ENV)
    assert result.exit_code == 1 and "DATABASE_URL" in result.output
    result = runner.invoke(app, ["--db-url", "postgresql://nope:nope@localhost:1/nope", "--dry-run"], env=ENV)
    assert result.exit_code == 1 and "cannot connect" in result.output and "nope:nope" not in result.output


def test_agno_chatter_is_silenced_unless_verbose(populated_url, model):
    import logging

    enrich(populated_url, "--only", "joins", "--dry-run")
    assert logging.getLogger("agno").level >= logging.CRITICAL
    enrich(populated_url, "--only", "joins", "--dry-run", "-v")
    assert logging.getLogger("agno").level == logging.DEBUG
