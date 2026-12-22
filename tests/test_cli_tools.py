"""streamhouse-tools: the agent tools as a command line, for agents that only have a shell (Claude Code skills)."""
import json

import pytest
from typer.testing import CliRunner

from streamhouse_ontology.cli.tools import app
from streamhouse_ontology.embedding.pipeline import EmbeddingPipeline
from tests.fakes import FakeEncoder

runner = CliRunner()


@pytest.fixture(autouse=True)
def clean_environment(monkeypatch, tmp_path):
    monkeypatch.delenv("ONTOLOGY_DB_URL", raising=False)
    monkeypatch.delenv("DATABASE_URL", raising=False)
    monkeypatch.chdir(tmp_path)  # no .env file to find


def call(url, *args, input=None):
    result = runner.invoke(app, [*args, "--db-url", url], input=input)
    assert result.exit_code == 0, result.output
    return json.loads(result.output)


def test_concepts_lists_the_tables(populated_url):
    assert "orders" in call(populated_url, "concepts") and "order_id" not in call(populated_url, "concepts")


def test_concepts_with_fields_includes_columns(populated_url):
    assert "order_id" in call(populated_url, "concepts", "--fields")


def test_describe_prints_the_table_as_json(populated_url):
    described = call(populated_url, "describe", "orders")
    assert described["found"] and described["table_name"] == "orders"
    assert {c["name"] for c in described["columns"]} >= {"order_id", "customer_id"}


def test_describe_of_an_unknown_name_is_found_false_with_suggestions_and_exit_zero(populated_url):
    result = call(populated_url, "describe", "ordrs")
    assert result["found"] is False and "orders" in result["did_you_mean"]


def test_join_path_between_two_tables(populated_url):
    result = call(populated_url, "join-path", "orders", "customers")
    assert result["found"] and "FROM" in result["from_clause"]


def test_ddl_of_a_table(populated_url):
    assert call(populated_url, "ddl", "orders")["ddl"].startswith("-- Kafka topic: orders_topic\nCREATE TABLE `orders`")


def test_validate_reads_sql_from_a_file(populated_url, tmp_path):
    sql = tmp_path / "q.sql"
    sql.write_text("SELECT order_id FROM orders")
    assert call(populated_url, "validate", "--file", str(sql))["valid"] is True


def test_validate_reads_sql_from_stdin_and_reports_problems(populated_url):
    result = call(populated_url, "validate", input="SELECT bogus FROM nowhere")
    assert any("nowhere" in w for w in result["warnings"])
    assert call(populated_url, "validate", input="SELEC 1 FROM")["valid"] is False


def test_validate_without_any_sql_is_an_error(populated_url):
    result = runner.invoke(app, ["validate", "--db-url", populated_url], input="")
    assert result.exit_code != 0 and "no SQL" in result.output


def test_search_uses_embeddings(populated_url, mocker):
    mocker.patch("streamhouse_ontology.cli.tools.EmbeddingPipeline", side_effect=lambda: EmbeddingPipeline(encoder=FakeEncoder()))
    from streamhouse_ontology.storage.queries import StorageLayer
    import psycopg
    from tests.fakes import build_ontology
    with psycopg.connect(populated_url, autocommit=True) as conn:
        EmbeddingPipeline(encoder=FakeEncoder()).embed_and_store(build_ontology().entities, StorageLayer(conn))
    hits = call(populated_url, "search", "orders placed by customers", "--limit", "3")
    assert len(hits) == 3 and {"id", "name", "score"} <= set(hits[0])


def test_search_without_an_embedding_endpoint_fails_cleanly(populated_url):
    result = runner.invoke(app, ["search", "orders", "--db-url", populated_url])
    assert result.exit_code == 1 and "EMBEDDING_URL" in result.output and "Traceback" not in result.output


def test_other_commands_do_not_need_the_embedding_endpoint(populated_url):
    assert call(populated_url, "describe", "orders")["found"]


def test_the_database_url_comes_from_the_environment(populated_url, monkeypatch):
    monkeypatch.setenv("ONTOLOGY_DB_URL", populated_url)
    result = runner.invoke(app, ["describe", "orders"])
    assert result.exit_code == 0 and json.loads(result.output)["found"]


def test_ontology_db_url_wins_over_database_url(populated_url, monkeypatch):
    monkeypatch.setenv("DATABASE_URL", "postgresql://nobody@localhost:1/none")
    monkeypatch.setenv("ONTOLOGY_DB_URL", populated_url)
    assert runner.invoke(app, ["describe", "orders"]).exit_code == 0


def test_missing_database_url_is_an_error():
    result = runner.invoke(app, ["describe", "orders"])
    assert result.exit_code != 0 and "ONTOLOGY_DB_URL" in result.output


def test_unreachable_database_fails_cleanly_without_echoing_the_url(monkeypatch):
    result = runner.invoke(app, ["describe", "orders", "--db-url", "postgresql://u:s3cret@localhost:1/none"])
    assert result.exit_code != 0 and "s3cret" not in result.output and "Traceback" not in result.output


def test_an_empty_database_says_so(db_url):
    import psycopg
    from streamhouse_ontology.storage import db
    with psycopg.connect(db_url, autocommit=True) as conn:
        db.migrate(conn)
    result = runner.invoke(app, ["concepts", "--db-url", db_url])
    assert result.exit_code != 0 and "empty" in result.output.lower()
