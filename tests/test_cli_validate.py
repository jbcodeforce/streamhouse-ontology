import json

import pytest
from typer.testing import CliRunner

from streamhouse_ontology.cli.validate import app

runner = CliRunner()

GOOD = {"id": "good", "description": "orders with customers",
        "sql": "SELECT o.order_id, c.email FROM orders o JOIN customers c ON o.customer_id = c.customer_id",
        "expected_columns": ["order_id", "email"], "entity_references": ["orders", "customers"]}
BAD = {"id": "bad", "description": "broken", "sql": "SELECT FROM WHERE ((("}
WARN = {"id": "warn", "description": "unknown column", "sql": "SELECT o.discount FROM orders o"}


@pytest.fixture
def golden(tmp_path):
    def write(*queries):
        f = tmp_path / "golden.json"
        f.write_text(json.dumps(list(queries)))
        return str(f)
    return write


@pytest.fixture(autouse=True)
def no_ambient_database(monkeypatch, tmp_path):
    monkeypatch.delenv("DATABASE_URL", raising=False)
    monkeypatch.chdir(tmp_path)  # no .env file


def run(golden_file, url, *args):
    return runner.invoke(app, ["--golden-queries", golden_file, "--db-url", url, *args])


def test_all_passing_exits_zero_and_lists_each_query(golden, populated_url):
    result = run(golden(GOOD, WARN), populated_url)
    assert result.exit_code == 0, result.output
    assert "PASS good" in result.output and "PASS warn" in result.output
    assert "2/2 passed" in result.output
    assert "discount" in result.output  # the warning is shown


def test_a_failing_query_exits_one_and_shows_why(golden, populated_url):
    result = run(golden(GOOD, BAD), populated_url)
    assert result.exit_code == 1
    assert "PASS good" in result.output and "FAIL bad" in result.output
    assert "syntax" in result.output and "1/2 passed" in result.output


def test_strict_turns_warnings_into_failures(golden, populated_url):
    assert run(golden(WARN), populated_url, "--strict").exit_code == 1


def test_json_output(golden, populated_url):
    result = run(golden(GOOD, BAD), populated_url, "--json")
    assert result.exit_code == 1
    data = json.loads(result.stdout)
    assert [(r["id"], r["passed"]) for r in data["results"]] == [("good", True), ("bad", False)]
    assert data["passed"] == 1 and data["total"] == 2


def test_database_url_can_come_from_the_environment(golden, populated_url):
    result = runner.invoke(app, ["--golden-queries", golden(GOOD)], env={"DATABASE_URL": populated_url})
    assert result.exit_code == 0, result.output


def test_missing_database_url_fails_cleanly(golden):
    result = runner.invoke(app, ["--golden-queries", golden(GOOD)])
    assert result.exit_code == 1
    assert "DATABASE_URL" in result.output and "Traceback" not in result.output


def test_unreachable_database_fails_cleanly(golden):
    result = run(golden(GOOD), "postgresql://nope:nope@localhost:1/nope")
    assert result.exit_code == 1
    assert "cannot connect" in result.output and "Traceback" not in result.output


def test_a_malformed_golden_file_fails_cleanly(tmp_path, populated_url):
    f = tmp_path / "bad.json"
    f.write_text("{oops")
    result = run(str(f), populated_url)
    assert result.exit_code == 1 and "not valid JSON" in result.output and "Traceback" not in result.output


def test_an_empty_ontology_database_is_reported(golden, db_url):
    result = run(golden(GOOD), db_url)  # nothing migrated or built yet
    assert result.exit_code == 1 and "build" in result.output
