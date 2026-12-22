import json

import pytest
from ossie.models import OssieDocument
from typer.testing import CliRunner

from streamhouse_ontology.cli.export import app
from streamhouse_ontology.enrichment.models import Suggestion
from streamhouse_ontology.ontology.models import Entity, Ontology
from streamhouse_ontology.ontology.ossie_export import ossie_data_type, to_ossie_document
from tests.fakes import build_ontology


@pytest.fixture(scope="module")
def document():
    return to_ossie_document(build_ontology())


def dataset(doc, name):
    return next(d for d in doc.datasets if d.name == name)


def field(doc, table, name):
    return next(f for f in dataset(doc, table).fields if f.name == name)


# --- datasets and fields ------------------------------------------------------------------

def test_tables_with_columns_become_datasets_and_sinks_without_columns_do_not(document):
    names = {d.name for d in document.datasets}
    assert {"orders", "customers", "regions", "rates", "products", "islands"} <= names
    assert not names & {"enriched", "orders_enriched", "viewers"}  # sink tables, no columns known


def test_a_dataset_carries_source_topic_primary_key_description_and_fields(document):
    orders = dataset(document, "orders")
    assert orders.source == "orders_topic" and orders.primary_key == ["order_id"]
    assert orders.description == "Customer orders"
    assert [f.name for f in orders.fields] == ["order_id", "customer_id", "currency", "amount", "ts"]
    assert field(document, "orders", "amount").expression.sql == "amount"
    assert dataset(document, "products").primary_key is None  # no key known


def test_the_event_time_column_is_a_time_dimension(document):
    ts = field(document, "orders", "ts")
    assert ts.dimension is not None and ts.dimension.is_time is True and ts.is_time_dimension()
    assert field(document, "orders", "amount").dimension is None


def test_streaming_semantics_travel_in_a_vendor_extension(document):
    (extension,) = dataset(document, "customers").nonportable_extensions
    assert extension.vendor_name == "STREAMHOUSE"
    assert extension.data["changelog_mode"] == "upsert" and extension.data["event_time_column"] == "ts"
    assert extension.data["watermark"] == "ts - INTERVAL '5' SECOND" and extension.data["topic"] == "customers"
    assert dataset(document, "islands").nonportable_extensions[0].data["event_time_column"] is None


@pytest.mark.parametrize(
    "flink_type,expected",
    [("INT", "Integer"), ("BIGINT", "Integer"), ("DECIMAL(10, 2)", "Decimal"), ("DOUBLE", "Float"), ("FLOAT", "Float"),
     ("BOOLEAN", "Boolean"), ("DATE", "Date"), ("TIME(3)", "Time"), ("TIMESTAMP(3)", "DateTime"),
     ("TIMESTAMP_LTZ(3)", "DateTimeTz"), ("TIMESTAMP(3) WITH LOCAL TIME ZONE", "DateTimeTz"),
     ("STRING", "String"), ("VARCHAR(20)", "String"), ("ROW<a INT>", "Opaque"), ("ARRAY<STRING>", "Opaque"),
     ("BYTES", "Opaque")],
)
def test_flink_types_map_to_ossie_logical_types(flink_type, expected):
    assert ossie_data_type(flink_type).value == expected


def test_an_unknown_column_type_leaves_the_datatype_out():
    assert ossie_data_type(None) is None


# --- relationships ------------------------------------------------------------------------

def test_known_joins_become_relationships_with_their_key_columns(document):
    rels = {(r.from_dataset, r.to): r for r in document.relationships}
    join = rels[("orders", "customers")]
    assert join.from_columns == ["customer_id"] and join.to_columns == ["customer_id"]
    assert ("customers", "regions") in rels
    assert len({r.name for r in document.relationships}) == len(document.relationships)


def test_a_temporal_join_is_marked_in_its_extension(document):
    temporal = [r for r in document.relationships if r.nonportable_extensions and r.nonportable_extensions[0].data.get("temporal")]
    assert temporal and all(r.nonportable_extensions[0].vendor_name == "STREAMHOUSE" for r in temporal)


# --- approved enrichments -----------------------------------------------------------------

def test_approved_enrichments_become_synonyms_metrics_and_relationships():
    ontology = build_ontology()
    enrichments = [
        Suggestion("synonym", "amount", "flink:orders.amount",
                   {"table": "orders", "description": "Order total in currency", "original_description": "Order total",
                    "synonyms": ["price", "total"]}),
        Suggestion("synonym", "orders", "flink:orders",
                   {"table": None, "description": None, "original_description": "Customer orders", "synonyms": ["purchases"]}),
        Suggestion("metric", "orders", "flink:orders",
                   {"name": "total_revenue", "description": "Revenue", "definition": "SUM(amount)", "dimensions": []}),
        Suggestion("join", "islands", "flink:islands",
                   {"target": "customers", "target_id": "flink:customers", "keys": [["x", "customer_id"]]}),
    ]
    doc = to_ossie_document(ontology, enrichments)

    assert tuple(field(doc, "orders", "amount").ai_context.synonyms) == ("price", "total")
    assert tuple(dataset(doc, "orders").ai_context.synonyms) == ("purchases",)
    (metric,) = dataset(doc, "orders").metrics
    assert (metric.name, metric.expression.sql) == ("total_revenue", "SUM(amount)")
    assert any((r.from_dataset, r.to, r.from_columns) == ("islands", "customers", ["x"]) for r in doc.relationships)


# --- validity -----------------------------------------------------------------------------

def test_the_document_survives_a_round_trip_through_ossies_own_loader(document):
    assert OssieDocument.from_ossie_yaml(document.to_ossie_yaml()) == document
    assert OssieDocument.from_ossie_json(document.to_ossie_json()) == document


def test_export_is_deterministic_and_named():
    assert to_ossie_document(build_ontology(), name="shop").name == "shop"
    assert to_ossie_document(build_ontology()) == to_ossie_document(build_ontology())


def test_an_ontology_without_any_table_with_columns_cannot_be_exported():
    with pytest.raises(ValueError, match="no tables with columns"):
        to_ossie_document(Ontology([Entity("t", "t", "EntityType", "", "dbt")], [], {}))


# --- the command --------------------------------------------------------------------------

def test_streamhouse_export_prints_a_valid_ossie_document(populated_url):
    result = CliRunner().invoke(app, ["--db-url", populated_url, "--name", "retail"])
    assert result.exit_code == 0, result.output
    doc = OssieDocument.from_ossie_yaml(result.stdout)
    assert doc.name == "retail" and {"orders", "customers"} <= {d.name for d in doc.datasets}


def test_streamhouse_export_can_write_json_to_a_file(populated_url, tmp_path):
    out = tmp_path / "ontology.json"
    result = CliRunner().invoke(app, ["--db-url", populated_url, "--format", "json", "-o", str(out)])
    assert result.exit_code == 0, result.output
    assert OssieDocument.from_ossie_json(out.read_text()).datasets and "written to" in result.output
    assert json.loads(out.read_text())["version"] == "0.3.0.dev0"


def test_streamhouse_export_includes_approved_enrichments(populated_url):
    import psycopg

    from streamhouse_ontology.storage.queries import StorageLayer

    with psycopg.connect(populated_url, autocommit=True) as conn:
        StorageLayer(conn).persist_enrichments([Suggestion(
            "metric", "orders", "flink:orders",
            {"name": "order_count", "description": "", "definition": "COUNT(*)", "dimensions": []})])
    result = CliRunner().invoke(app, ["--db-url", populated_url])
    doc = OssieDocument.from_ossie_yaml(result.stdout)
    assert [m.name for m in dataset(doc, "orders").metrics] == ["order_count"]


def test_streamhouse_export_of_an_empty_database_fails_cleanly(db_url):
    result = CliRunner().invoke(app, ["--db-url", db_url])
    assert result.exit_code == 1 and "streamhouse-build" in result.output and "Traceback" not in result.output
