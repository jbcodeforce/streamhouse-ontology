"""Tools prefer curated tables (gold) over raw ones (bronze) and always give the name the cluster uses."""
import math

import pytest

from streamhouse_ontology.agent.tools import AgentTools
from streamhouse_ontology.embedding.pipeline import EmbeddingPipeline
from streamhouse_ontology.ontology.models import Entity, FlinkMetadata, Ontology, Relationship
from streamhouse_ontology.storage.queries import StorageLayer


def table(entity_id, name, description=""):
    return Entity(id=entity_id, name=name, type="EntityType", description=description, source="dbt")


def column_of(table_entity):
    column = Entity(id=f"{table_entity.id}.transaction_id", name="transaction_id", type="ValueType", description="", source="dbt")
    edge = Relationship(id=f"{table_entity.id}->transaction_id", source_entity_id=table_entity.id, target_entity_id=column.id,
                        type="has_field", metadata={"flink_type": "STRING"})
    return column, edge


def layered_ontology() -> Ontology:
    """The raw CDC table `cdc.public.transactions` (bronze), its staging model and the gold dimension."""
    tables = [table("dbt:source:cdc.transactions", "transactions", "raw payments"),
              table("dbt:src_transactions", "src_transactions", "staged payments"),
              table("dbt:dim_transactions", "dim_transactions", "curated payments"),
              table("dbt:dim_customers", "dim_customers", "customers"),
              table("dbt:src_cards", "src_cards", "cards")]
    columns = [column_of(t) for t in tables]
    relationships = [edge for _, edge in columns] + [
        Relationship(id="ref1", source_entity_id="dbt:src_transactions", target_entity_id="dbt:source:cdc.transactions", type="references"),
        Relationship(id="ref2", source_entity_id="dbt:dim_transactions", target_entity_id="dbt:src_transactions", type="references"),
        Relationship(id="j1", source_entity_id="dbt:source:cdc.transactions", target_entity_id="dbt:dim_customers", type="joins_to",
                     metadata={"keys": [["customer_id", "customer_id"]], "join_type": "inner"}),
    ]
    metadata = {"dbt:source:cdc.transactions": FlinkMetadata(
        entity_id="dbt:source:cdc.transactions", primary_key=[], topic_name="cdc.public.transactions", table_name="cdc.public.transactions")}
    return Ontology(entities=tables + [c for c, _ in columns], relationships=relationships, flink_metadata=metadata)


@pytest.fixture
def tools(db_conn):
    store = StorageLayer(db_conn)
    store.persist_ontology(layered_ontology())
    return AgentTools(store)


# --- describe_concept ------------------------------------------------------------------------------

def test_a_business_term_resolves_to_the_gold_table_and_lists_the_lower_layers(tools):
    result = tools.describe_concept("transactions")
    assert (result["name"], result["table_name"], result["layer"]) == ("dim_transactions", "dim_transactions", "gold")
    assert result["resolved_from"] == "transactions"
    assert result["also_available"] == [{"table_name": "src_transactions", "layer": "silver"},
                                        {"table_name": "cdc.public.transactions", "layer": "bronze"}]


def test_the_exact_cluster_name_of_a_raw_table_is_honoured_with_a_pointer_to_the_gold_table(tools):
    result = tools.describe_concept("cdc.public.transactions")
    assert (result["name"], result["table_name"], result["layer"]) == ("transactions", "cdc.public.transactions", "bronze")
    assert "resolved_from" not in result
    assert result["preferred"]["table_name"] == "dim_transactions" and result["preferred"]["layer"] == "gold"


def test_an_exact_silver_table_also_points_to_the_gold_one(tools):
    result = tools.describe_concept("src_transactions")
    assert result["layer"] == "silver" and result["preferred"]["table_name"] == "dim_transactions"
    assert "resolved_from" not in result


def test_a_gold_table_has_no_preferred_alternative(tools):
    result = tools.describe_concept("dim_transactions")
    assert "preferred" not in result and "resolved_from" not in result and result["layer"] == "gold"


def test_a_table_without_siblings_is_described_as_before(tools):
    result = tools.describe_concept("dim_customers")
    assert (result["name"], result["table_name"]) == ("dim_customers", "dim_customers")
    assert "also_available" not in result and "preferred" not in result


def test_a_staging_table_without_a_gold_sibling_is_returned_for_its_term(tools):
    result = tools.describe_concept("cards")
    assert result["name"] == "src_cards" and result["resolved_from"] == "cards" and result["layer"] == "silver"


def test_lineage_and_joins_name_tables_as_the_cluster_does(tools):
    result = tools.describe_concept("src_transactions")
    assert result["upstream"] == ["cdc.public.transactions"] and result["downstream"] == ["dim_transactions"]
    assert tools.describe_concept("cdc.public.transactions")["joins"][0]["table"] == "dim_customers"


def test_a_column_name_still_lists_its_tables(tools):
    assert tools.describe_concept("transaction_id")["kind"] == "column"


# --- get_table_ddl and find_join_path ----------------------------------------------------------------

def test_ddl_of_a_term_is_the_gold_table_named_as_on_the_cluster(tools):
    ddl = tools.get_table_ddl("transactions")["ddl"]
    assert ddl.startswith("CREATE TABLE `dim_transactions`")


def test_ddl_of_a_raw_table_is_declared_with_its_cluster_name_and_needs_no_topic_comment(tools):
    ddl = tools.get_table_ddl("cdc.public.transactions")["ddl"]
    assert ddl.startswith("CREATE TABLE `cdc.public.transactions`") and "Kafka topic" not in ddl


def test_join_path_uses_cluster_names_in_the_from_clause(tools):
    result = tools.find_join_path("cdc.public.transactions", "dim_customers")
    assert result["found"] and result["path"] == ["cdc.public.transactions", "dim_customers"]
    assert result["from_clause"].startswith("FROM `cdc.public.transactions`")
    assert "`cdc.public.transactions`.`customer_id` = `dim_customers`.`customer_id`" in result["from_clause"]


# --- search_semantic ---------------------------------------------------------------------------------

class AngleEncoder:
    """Text to a unit vector at a chosen cosine from the query direction (keyword in the text picks it)."""

    def __init__(self, cosines):
        self.cosines = cosines

    def __call__(self, texts):
        return [self.vector(t) for t in texts]

    def vector(self, text):
        cos = next((c for key, c in self.cosines.items() if key in text), 0.0)
        vector = [0.0] * 384
        vector[0], vector[1] = cos, math.sqrt(1 - cos * cos)
        return vector


def searching(db_conn, cosines):
    store = StorageLayer(db_conn)
    store.persist_ontology(layered_ontology())
    pipeline = EmbeddingPipeline(encoder=AngleEncoder({**cosines, "QUERY": 1.0}))
    pipeline.embed_and_store(layered_ontology().entities, store)
    return AgentTools(store, pipeline)


def test_search_prefers_gold_among_nearly_equal_hits_and_reports_names_and_layers(db_conn):
    tools = searching(db_conn, {"raw payments": 0.99, "staged payments": 0.985, "curated payments": 0.975})
    hits = [h for h in tools.search_semantic("QUERY", limit=3) if h["type"] == "EntityType"]
    assert [h["table_name"] for h in hits] == ["dim_transactions", "src_transactions", "cdc.public.transactions"]
    assert [h["layer"] for h in hits] == ["gold", "silver", "bronze"]
    assert hits[0]["score"] == pytest.approx(0.975)  # the reported score stays the cosine similarity


def test_search_does_not_let_the_layer_beat_a_clearly_better_match(db_conn):
    tools = searching(db_conn, {"raw payments": 0.95, "curated payments": 0.5})
    tables = [h for h in tools.search_semantic("QUERY", limit=3) if h["type"] == "EntityType"]
    assert tables[0]["table_name"] == "cdc.public.transactions"


def test_search_returns_at_most_limit_hits(db_conn):
    assert len(searching(db_conn, {"raw payments": 0.99}).search_semantic("QUERY", limit=2)) == 2
