"""The golden queries: Flink SQL an agent should be able to write for the platform in golden_ontology.sql.

The ontology is built with the real extractor and builder and stored in PostgreSQL; every query is run through
the real validator (AgentTools.validate_flink_sql) with warnings treated as failures. The negative file holds SQL
that must be caught, each with the message it must produce.
"""
import json
from pathlib import Path

import psycopg
import pytest
from typer.testing import CliRunner

from streamhouse_ontology.agent.golden import check_golden_query, load_golden_queries
from streamhouse_ontology.agent.tools import AgentTools
from streamhouse_ontology.cli.validate import app as validate_app
from streamhouse_ontology.extractors.flink_sql_extractor import FlinkSqlExtractor
from streamhouse_ontology.ontology.builder import OntologyBuilder
from streamhouse_ontology.storage import db
from streamhouse_ontology.storage.queries import StorageLayer

HERE = Path(__file__).parent
POSITIVE_FILE = HERE / "golden_queries.json"
NEGATIVE_FILE = HERE / "golden_negative_queries.json"
POSITIVE = load_golden_queries(POSITIVE_FILE)
NEGATIVE = load_golden_queries(NEGATIVE_FILE)

# what the plan asks the golden queries to cover
REQUIRED_CATEGORIES = {"select", "aggregation", "window", "join", "left_join", "temporal_join", "upsert"}


@pytest.fixture(scope="module")
def golden_url(module_db_url):
    """A database holding the ontology built from golden_ontology.sql."""
    entities, relationships, meta = FlinkSqlExtractor().extract((HERE / "golden_ontology.sql").read_text())
    builder = OntologyBuilder()
    ontology = builder.merge(flink_entities=entities, flink_relationships=relationships, flink_metadata=meta)
    assert builder.warnings == [], builder.warnings  # the fixture itself must be clean
    with psycopg.connect(module_db_url, autocommit=True) as conn:
        db.migrate(conn)
        StorageLayer(conn).persist_ontology(ontology)
    return module_db_url


@pytest.fixture(scope="module")
def tools(golden_url):
    conn = psycopg.connect(golden_url, autocommit=True)
    yield AgentTools(StorageLayer(conn))
    conn.close()


# --- the files themselves -----------------------------------------------------------------

def test_there_are_at_least_twenty_golden_queries_with_unique_ids():
    ids = [q["id"] for q in POSITIVE]
    assert len(ids) >= 20 and len(set(ids)) == len(ids)


def test_the_golden_queries_cover_the_required_categories():
    assert REQUIRED_CATEGORIES <= {q["category"] for q in POSITIVE}
    assert any("LEFT JOIN" in q["sql"] and "SYSTEM_TIME" not in q["sql"] for q in POSITIVE)
    assert any("TUMBLE(" in q["sql"] for q in POSITIVE) and any("OVER (" in q["sql"] for q in POSITIVE)


def test_every_golden_query_states_its_expected_columns_and_the_concepts_it_uses():
    for q in POSITIVE:
        assert q.get("expected_columns") and q.get("entity_references") and q.get("description"), q["id"]


def test_negative_ids_are_unique_and_each_says_what_it_expects():
    ids = [q["id"] for q in NEGATIVE]
    assert len(set(ids)) == len(ids)
    for q in NEGATIVE:
        assert q["expect"].get("errors") or q["expect"].get("warnings"), q["id"]


# --- the harness --------------------------------------------------------------------------

@pytest.mark.parametrize("query", POSITIVE, ids=[q["id"] for q in POSITIVE])
def test_golden_query_passes_without_errors_or_warnings(tools, query):
    result = check_golden_query(tools, query, strict=True)
    assert result["passed"], f"{query['id']}: errors={result['errors']} warnings={result['warnings']}"
    assert result["errors"] == [] and result["warnings"] == []


@pytest.mark.parametrize("query", NEGATIVE, ids=[q["id"] for q in NEGATIVE])
def test_bad_query_is_caught_with_the_expected_message(tools, query):
    result = check_golden_query(tools, query, strict=True)
    assert result["passed"] is False, f"{query['id']} should have been rejected"
    for kind in ("errors", "warnings"):
        messages = [m.lower() for m in result[kind]]
        for fragment in query["expect"].get(kind, []):
            assert any(fragment.lower() in m for m in messages), f"{query['id']}: no {kind[:-1]} with {fragment!r} in {result[kind]}"


def test_errors_and_warnings_differ_in_what_they_block_without_strict_mode(tools):
    warned = next(q for q in NEGATIVE if q["id"] == "unknown_table")
    broken = next(q for q in NEGATIVE if q["id"] == "syntax_error")
    assert check_golden_query(tools, warned, strict=False)["passed"] is True  # advisory only
    assert check_golden_query(tools, broken, strict=False)["passed"] is False


# --- the same files through the command line ----------------------------------------------

def run_cli(url, file, *args):
    return CliRunner().invoke(validate_app, ["--golden-queries", str(file), "--db-url", url, *args])


def test_streamhouse_validate_passes_the_golden_file_in_strict_mode(golden_url):
    result = run_cli(golden_url, POSITIVE_FILE, "--strict")
    assert result.exit_code == 0, result.output
    assert f"{len(POSITIVE)}/{len(POSITIVE)} passed" in result.output


def test_streamhouse_validate_fails_the_negative_file(golden_url):
    result = run_cli(golden_url, NEGATIVE_FILE, "--strict", "--json")
    assert result.exit_code == 1
    data = json.loads(result.stdout)
    assert data["passed"] == 0 and data["total"] == len(NEGATIVE)


def test_the_validator_really_consults_the_ontology(tools):
    assert tools.validate_flink_sql("SELECT 1")["checked"] == {"syntax": True, "ontology": True, "cluster": False}
    stored = {e.name for e in tools.store.query_all_entities("EntityType")}
    assert {"orders", "customers", "regions", "products", "order_items", "rates", "page_views", "audit_log"} <= stored


def test_the_harness_notices_a_golden_query_that_stops_being_true(tools):
    broken = {**next(q for q in POSITIVE if q["id"] == "orders_with_customers"),
              "sql": "SELECT o.order_id, c.email FROM orders o JOIN customers c ON o.order_id = c.customer_id"}
    assert check_golden_query(tools, broken, strict=True)["passed"] is False
