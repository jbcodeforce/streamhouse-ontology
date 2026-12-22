"""Medallion layers: curated dimensions and facts (gold) outrank staging (silver) and raw sources (bronze)."""
import pytest

from streamhouse_ontology.ontology.layers import base_name, layer_of, layer_rank, physical_name
from streamhouse_ontology.ontology.models import Entity, FlinkMetadata


def table(entity_id, name):
    return Entity(id=entity_id, name=name, type="EntityType", description="", source="dbt")


@pytest.mark.parametrize("entity_id, name, layer", [
    ("dbt:dim_customers", "dim_customers", "gold"),
    ("dbt:fct_crm_summary", "fct_crm_summary", "gold"),
    ("dbt:fact_sales", "fact_sales", "gold"),
    ("dbt:DIM_Customers", "DIM_Customers", "gold"),
    ("dbt:src_cards", "src_cards", "silver"),
    ("dbt:stg_orders", "stg_orders", "silver"),
    ("dbt:source:cdc.transactions", "transactions", "bronze"),
    ("flink:orders", "orders", None),
    ("schema_registry:country_codes-value", "country_codes_value", None),
])
def test_layer_of(entity_id, name, layer):
    assert layer_of(table(entity_id, name)) == layer


def test_a_dbt_source_is_bronze_even_when_its_name_has_a_gold_prefix():
    assert layer_of(table("dbt:source:cdc.dim_things", "dim_things")) == "bronze"


def test_layer_rank_orders_gold_over_silver_over_unknown_over_bronze():
    assert layer_rank("gold") > layer_rank("silver") > layer_rank(None) > layer_rank("bronze")


@pytest.mark.parametrize("name, base", [
    ("dim_transactions", "transactions"), ("src_cards", "cards"), ("SRC_Cards", "cards"),
    ("cdc.public.transactions", "transactions"), ("orders", "orders"), ("dim_fct_x", "fct_x"),
])
def test_base_name_strips_one_layer_prefix_and_any_qualifier(name, base):
    assert base_name(name) == base


def test_physical_name_is_the_declared_table_name_else_the_entity_name():
    entity = table("dbt:source:cdc.transactions", "transactions")
    assert physical_name(entity, FlinkMetadata(entity_id=entity.id, primary_key=[], table_name="cdc.public.transactions")) == "cdc.public.transactions"
    assert physical_name(entity, FlinkMetadata(entity_id=entity.id, primary_key=[])) == "transactions"
    assert physical_name(entity, None) == "transactions"
