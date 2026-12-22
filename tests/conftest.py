"""Shared fixtures. Tests needing PostgreSQL use a throwaway database on the
pgvector instance from docker-compose.yaml (override with TEST_DATABASE_ADMIN_URL)."""
import contextlib
import os
import uuid

import psycopg
import pytest
from psycopg import sql

from streamhouse_ontology.storage import db

ADMIN_URL = os.environ.get(
    "TEST_DATABASE_ADMIN_URL", "postgresql://ontology:ontology@localhost:5433/postgres"
)


@pytest.fixture(autouse=True)
def no_embedding_endpoint(monkeypatch):
    """Tests must not depend on the embedding server set up in the developer's shell."""
    for name in ("EMBEDDING_URL", "EMBEDDING_MODEL", "EMBEDDING_API_KEY"):
        monkeypatch.delenv(name, raising=False)


@contextlib.contextmanager
def temporary_database():
    """Create a fresh, empty (not migrated) database on the test server; yield its URL; drop it afterwards."""
    try:
        admin = psycopg.connect(ADMIN_URL, autocommit=True, connect_timeout=3)
    except psycopg.OperationalError as exc:
        pytest.skip(f"PostgreSQL not reachable at {ADMIN_URL} (./scripts/start_postgresql.sh): {exc}")

    name = f"ontology_test_{uuid.uuid4().hex[:12]}"
    admin.execute(sql.SQL("CREATE DATABASE {}").format(sql.Identifier(name)))
    try:
        yield psycopg.conninfo.make_conninfo(ADMIN_URL, dbname=name)
    finally:
        admin.execute(sql.SQL("DROP DATABASE {} WITH (FORCE)").format(sql.Identifier(name)))
        admin.close()


@pytest.fixture
def db_url():
    """URL of a fresh, empty (not migrated) temporary database; dropped afterwards."""
    with temporary_database() as url:
        yield url


@pytest.fixture(scope="module")
def module_db_url():
    """Like db_url, but shared by all tests of a module (for read-only suites over one built ontology)."""
    with temporary_database() as url:
        yield url


@pytest.fixture
def db_conn(db_url):
    """Yield a connection to a fresh, migrated, temporary database."""
    conn = psycopg.connect(db_url, autocommit=True)
    try:
        db.migrate(conn)
        yield conn
    finally:
        conn.close()


@pytest.fixture
def sample_ontology():
    """Small orders/customers ontology as plain dicts shaped like the storage tables."""
    return {
        "entities": [
            {"id": "e_orders", "name": "orders", "type": "EntityType",
             "description": "Customer orders", "source": "dbt"},
            {"id": "e_customers", "name": "customers", "type": "EntityType",
             "description": "Customer dimension", "source": "dbt"},
            {"id": "e_order_id", "name": "order_id", "type": "ValueType",
             "description": "Order identifier", "source": "dbt"},
            {"id": "e_customer_id", "name": "customer_id", "type": "ValueType",
             "description": "Customer identifier", "source": "schema_registry"},
        ],
        "relationships": [
            {"id": "r1", "source_entity_id": "e_orders", "target_entity_id": "e_order_id",
             "type": "has_field", "metadata": {}},
            {"id": "r2", "source_entity_id": "e_orders", "target_entity_id": "e_customers",
             "type": "joins_to", "metadata": {"key": "customer_id"}},
        ],
        "flink_metadata": [
            {"entity_id": "e_orders", "primary_key": ["order_id"],
             "event_time_column": "order_time",
             "watermark_strategy": "order_time - INTERVAL '5' SECOND",
             "changelog_mode": "append", "topic_name": "orders"},
        ],
    }


@pytest.fixture
def built_ontology(tmp_path, mocker):
    """An Ontology built by the real extractors and builder from a dbt project, Flink SQL and a registry subject."""
    import json

    from streamhouse_ontology.extractors.dbt_extractor import DbtExtractor
    from streamhouse_ontology.extractors.flink_sql_extractor import FlinkSqlExtractor
    from streamhouse_ontology.extractors.schema_registry_extractor import SchemaRegistryExtractor
    from streamhouse_ontology.ontology.builder import OntologyBuilder

    root = tmp_path / "dbt"
    (root / "models").mkdir(parents=True)
    (root / "dbt_project.yml").write_text("name: p\n")
    (root / "models" / "s.yml").write_text(
        "version: 2\nmodels:\n  - name: orders\n    description: Orders\n"
        "    columns:\n      - name: order_id\n        description: Key\n")
    dbt_entities, dbt_rels = DbtExtractor(str(root)).extract()
    flink_entities, flink_rels, meta = FlinkSqlExtractor().extract(
        "CREATE TABLE orders (order_id INT, ts TIMESTAMP(3), PRIMARY KEY (order_id) NOT ENFORCED,"
        " WATERMARK FOR ts AS ts - INTERVAL '1' SECOND) WITH ('topic'='orders');"
        "INSERT INTO summary SELECT o.order_id FROM orders o JOIN customers c ON o.cid = c.id;")
    response = mocker.Mock()
    response.json.return_value = {"schema": json.dumps({"type": "record", "name": "Order", "fields": [
        {"name": "order_id", "type": "long"},
        {"name": "address", "type": {"type": "record", "name": "Address", "fields": [{"name": "city", "type": "string"}]}}]})}
    mocker.patch("requests.get", return_value=response)
    sr_entities, sr_rels = SchemaRegistryExtractor("http://sr").extract("orders-value")
    return OntologyBuilder().merge(
        dbt_entities=dbt_entities, dbt_relationships=dbt_rels,
        flink_entities=flink_entities, flink_relationships=flink_rels, flink_metadata=meta,
        schema_entities=sr_entities, schema_relationships=sr_rels)


@pytest.fixture
def tools(db_conn):
    """AgentTools over a stored, embedded ontology (fakes.build_ontology) with a fake encoder."""
    from streamhouse_ontology.agent.tools import AgentTools
    from streamhouse_ontology.embedding.pipeline import EmbeddingPipeline
    from streamhouse_ontology.storage.queries import StorageLayer
    from tests.fakes import FakeEncoder, build_ontology

    store = StorageLayer(db_conn)
    ontology = build_ontology()
    store.persist_ontology(ontology)
    pipeline = EmbeddingPipeline(encoder=FakeEncoder())
    pipeline.embed_and_store(ontology.entities, store)
    return AgentTools(store, pipeline)


@pytest.fixture
def populated_url(db_url):
    """URL of a migrated database that already holds fakes.build_ontology()."""
    from streamhouse_ontology.storage.queries import StorageLayer
    from tests.fakes import build_ontology

    with psycopg.connect(db_url, autocommit=True) as conn:
        db.migrate(conn)
        StorageLayer(conn).persist_ontology(build_ontology())
    return db_url


@pytest.fixture
def sample_sources(tmp_path):
    """A dbt project and a Flink SQL file that describe the same `orders` table."""
    dbt = tmp_path / "dbt"
    (dbt / "models").mkdir(parents=True)
    (dbt / "dbt_project.yml").write_text("name: p\n")
    (dbt / "models" / "s.yml").write_text(
        "version: 2\nmodels:\n  - name: orders\n    description: Orders\n"
        "    columns:\n      - name: order_id\n        description: Key\n")
    sql = tmp_path / "flink.sql"
    sql.write_text(
        "CREATE TABLE orders (order_id INT, customer_id INT, ts TIMESTAMP(3), PRIMARY KEY (order_id) NOT ENFORCED,"
        " WATERMARK FOR ts AS ts - INTERVAL '1' SECOND) WITH ('topic'='orders');\n"
        "INSERT INTO summary SELECT o.order_id FROM orders o JOIN customers c ON o.customer_id = c.id;\n")
    return {"dbt": dbt, "sql": sql}
