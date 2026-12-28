"""cluster_tables: the names the cluster knows the ontology's tables by."""
from query_assistant.ontology_db import cluster_tables
from streamhouse_ontology.ontology.models import Entity, FlinkMetadata, Ontology


def table(entity_id, name):
    return Entity(id=entity_id, name=name, type="EntityType", description="", source="dbt")


def test_cluster_tables_uses_the_declared_table_name():
    ontology = Ontology(
        entities=[table("dbt:source:cdc.transactions", "transactions"), table("dbt:dim_customers", "dim_customers")],
        relationships=[],
        flink_metadata={"dbt:source:cdc.transactions": FlinkMetadata("dbt:source:cdc.transactions", [], table_name="cdc.public.transactions")})
    assert cluster_tables(ontology) == ["cdc.public.transactions", "dim_customers"]


def test_cluster_tables_ignores_columns_and_lists_each_table_once_sorted():
    column = Entity(id="dbt:a.x", name="x", type="ValueType", description="", source="dbt")
    ontology = Ontology(entities=[table("dbt:b", "b"), table("flink:b", "b"), table("dbt:a", "a"), column],
                        relationships=[], flink_metadata={})
    assert cluster_tables(ontology) == ["a", "b"]


def test_cluster_tables_does_not_guess_a_name_from_the_topic():
    ontology = Ontology(entities=[table("dbt:a", "a")], relationships=[],
                        flink_metadata={"dbt:a": FlinkMetadata("dbt:a", [], topic_name="a_topic")})
    assert cluster_tables(ontology) == ["a"]
