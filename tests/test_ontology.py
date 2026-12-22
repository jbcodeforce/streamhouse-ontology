import json
import logging

import pytest

from streamhouse_ontology.ontology.builder import OntologyBuilder
from streamhouse_ontology.ontology.models import (
    Entity,
    FlinkMetadata,
    Ontology,
    Relationship,
)


def test_entity_creation():
    e = Entity(id="1", name="orders", type="EntityType", description="...", source="dbt")
    assert e.name == "orders"
    assert e.type == "EntityType"


def test_entity_iri_is_optional():
    e = Entity(id="1", name="orders", type="EntityType", description="", source="dbt")
    assert e.iri is None


def test_relationship_metadata_defaults_to_independent_empty_dicts():
    a = Relationship(id="r1", source_entity_id="1", target_entity_id="2", type="has_field")
    b = Relationship(id="r2", source_entity_id="1", target_entity_id="3", type="has_field")
    a.metadata["logical_type"] = "decimal"
    assert b.metadata == {}


def test_flink_metadata_defaults_are_unsafe_for_temporal_joins():
    m = FlinkMetadata(entity_id="orders", primary_key=["order_id"])
    assert m.event_time_column is None
    assert m.watermark_strategy is None
    assert m.changelog_mode == "append"
    assert m.topic_name is None


def test_ontology_holds_entities_relationships_and_flink_metadata():
    e = Entity(id="1", name="orders", type="EntityType", description="", source="dbt")
    m = FlinkMetadata(entity_id="1", primary_key=["order_id"], topic_name="orders")
    o = Ontology(entities=[e], relationships=[], flink_metadata={"1": m})
    assert o.entities[0].name == "orders"
    assert o.flink_metadata["1"].topic_name == "orders"


# --- OntologyBuilder ----------------------------------------------------------------------

def ent(id, name, type="EntityType", source="dbt", description=""):
    return Entity(id=id, name=name, type=type, description=description, source=source)


def rel(id, source, target, type="has_field", **metadata):
    return Relationship(id=id, source_entity_id=source, target_entity_id=target, type=type, metadata=metadata)


def merge(**kwargs):
    builder = OntologyBuilder()
    return builder.merge(**kwargs), builder


def ids(ontology):
    return [e.id for e in ontology.entities]


def edges(ontology, type_=None):
    return {(r.source_entity_id, r.target_entity_id) for r in ontology.relationships if type_ in (None, r.type)}


def three_sources():
    """orders known to dbt, Flink (topic 'orders') and Schema Registry (subject orders-value, record Order)."""
    return dict(
        dbt_entities=[ent("dbt:orders", "orders", description="Orders"), ent("dbt:orders.order_id", "order_id", "ValueType")],
        dbt_relationships=[rel("d1", "dbt:orders", "dbt:orders.order_id")],
        flink_entities=[
            ent("flink:orders", "orders", source="flink"),
            ent("flink:orders.order_id", "order_id", "ValueType", "flink"),
            ent("flink:orders.order_time", "order_time", "ValueType", "flink"),
        ],
        flink_relationships=[
            rel("f1", "flink:orders", "flink:orders.order_id", data_type="INT"),
            rel("f2", "flink:orders", "flink:orders.order_time", data_type="TIMESTAMP(3)"),
        ],
        flink_metadata={"flink:orders": FlinkMetadata("flink:orders", ["order_id"], "order_time",
                                                       "order_time - INTERVAL '5' SECOND", "append", "orders")},
        schema_entities=[
            ent("schema_registry:orders-value", "Order", source="schema_registry"),
            ent("schema_registry:orders-value.order_id", "order_id", "ValueType", "schema_registry"),
        ],
        schema_relationships=[rel("s1", "schema_registry:orders-value", "schema_registry:orders-value.order_id",
                                  data_type="long", flink_type="BIGINT")],
    )


def test_ontology_builder_merges_sources():
    ontology, _ = merge(**three_sources())

    assert ids(ontology) == ["dbt:orders", "dbt:orders.order_id", "flink:orders.order_time"]
    assert edges(ontology, "has_field") == {("dbt:orders", "dbt:orders.order_id"), ("dbt:orders", "flink:orders.order_time")}
    assert list(ontology.flink_metadata) == ["dbt:orders"]
    assert ontology.flink_metadata["dbt:orders"].entity_id == "dbt:orders"
    assert ontology.flink_metadata["dbt:orders"].event_time_column == "order_time"


def test_has_field_edges_from_all_sources_collapse_and_combine_their_metadata():
    ontology, _ = merge(**three_sources())
    (edge,) = [r for r in ontology.relationships if r.target_entity_id == "dbt:orders.order_id"]
    assert edge.id == "d1"  # first source wins
    assert edge.metadata == {"data_type": "INT", "flink_type": "BIGINT"}  # Flink's data_type beats SR's


def test_none_metadata_values_are_filled_from_later_sources():
    ontology, _ = merge(
        dbt_entities=[ent("a", "t"), ent("a.c", "c", "ValueType")],
        dbt_relationships=[rel("r1", "a", "a.c", logical_type=None, nullable=False)],
        schema_entities=[ent("schema_registry:t", "t", source="schema_registry"),
                         ent("schema_registry:t.c", "c", "ValueType", "schema_registry")],
        schema_relationships=[rel("r2", "schema_registry:t", "schema_registry:t.c", logical_type="decimal", nullable=True)],
    )
    assert ontology.relationships[0].metadata == {"logical_type": "decimal", "nullable": False}


def test_entities_merge_by_name_case_insensitively_across_sources():
    ontology, _ = merge(dbt_entities=[ent("dbt:Orders", "Orders")], flink_entities=[ent("flink:orders", "orders", source="flink")])
    assert ids(ontology) == ["dbt:Orders"]


def test_first_source_wins_id_name_and_source_and_empty_descriptions_are_filled():
    ontology, _ = merge(
        dbt_entities=[ent("dbt:orders", "Orders", description="")],
        flink_entities=[Entity("flink:orders", "orders", "EntityType", "From Flink", "flink", iri="http://x/orders")],
    )
    (e,) = ontology.entities
    assert (e.id, e.name, e.source, e.description, e.iri) == ("dbt:orders", "Orders", "dbt", "From Flink", "http://x/orders")


def test_non_empty_description_of_the_first_source_is_kept():
    ontology, _ = merge(
        dbt_entities=[ent("dbt:orders", "orders", description="dbt says")],
        flink_entities=[ent("flink:orders", "orders", source="flink", description="flink says")],
    )
    assert ontology.entities[0].description == "dbt says"


def test_same_name_entities_of_one_source_are_never_merged():
    ontology, _ = merge(
        dbt_entities=[ent("dbt:orders", "orders"), ent("dbt:source:cc.orders", "orders")],
        dbt_relationships=[rel("r", "dbt:orders", "dbt:source:cc.orders", "references")],
    )
    assert ids(ontology) == ["dbt:orders", "dbt:source:cc.orders"]
    assert edges(ontology, "references") == {("dbt:orders", "dbt:source:cc.orders")}


def test_columns_merge_per_table_not_by_column_name_alone():
    ontology, _ = merge(
        dbt_entities=[ent("dbt:orders", "orders"), ent("dbt:orders.customer_id", "customer_id", "ValueType"),
                      ent("dbt:customers", "customers"), ent("dbt:customers.customer_id", "customer_id", "ValueType")],
        dbt_relationships=[rel("a", "dbt:orders", "dbt:orders.customer_id"), rel("b", "dbt:customers", "dbt:customers.customer_id")],
        flink_entities=[ent("flink:orders", "orders", source="flink"),
                        ent("flink:orders.customer_id", "customer_id", "ValueType", "flink")],
        flink_relationships=[rel("c", "flink:orders", "flink:orders.customer_id")],
    )
    assert ids(ontology) == ["dbt:orders", "dbt:orders.customer_id", "dbt:customers", "dbt:customers.customer_id"]


def test_schema_registry_record_links_to_the_flink_table_through_the_topic():
    ontology, builder = merge(
        flink_entities=[ent("flink:orders_tbl", "orders_tbl", source="flink")],
        flink_metadata={"flink:orders_tbl": FlinkMetadata("flink:orders_tbl", [], topic_name="orders")},
        schema_entities=[ent("schema_registry:orders-value", "Order", source="schema_registry")],
    )
    assert ids(ontology) == ["flink:orders_tbl"]
    assert any("orders-value" in m and "topic" in m for m in builder.warnings + builder.merges)


def test_schema_registry_record_links_by_record_name_when_there_is_no_topic_match():
    ontology, _ = merge(
        dbt_entities=[ent("dbt:order", "order")],
        schema_entities=[ent("schema_registry:payments-value", "Order", source="schema_registry")],
    )
    assert ids(ontology) == ["dbt:order"]


def test_schema_registry_record_links_when_its_topic_equals_a_table_name():
    ontology, _ = merge(
        dbt_entities=[ent("dbt:orders", "orders")],
        schema_entities=[ent("schema_registry:orders-value", "Order", source="schema_registry")],
    )
    assert ids(ontology) == ["dbt:orders"]


def test_unrelated_schema_registry_record_is_added_as_its_own_entity():
    ontology, _ = merge(
        dbt_entities=[ent("dbt:orders", "orders")],
        schema_entities=[ent("schema_registry:payments-value", "Payment", source="schema_registry")],
    )
    assert ids(ontology) == ["dbt:orders", "schema_registry:payments-value"]


def test_nested_schema_registry_records_are_never_merged_by_name():
    sr = "schema_registry"
    ontology, _ = merge(
        dbt_entities=[ent("dbt:value", "Value")],
        schema_entities=[
            ent("schema_registry:orders-value", "Envelope", source=sr),
            ent("schema_registry:orders-value#before", "Value", source=sr),
            ent("schema_registry:orders-value#after", "Value", source=sr),
            ent("schema_registry:orders-value#after.id", "id", "ValueType", sr),
        ],
        schema_relationships=[rel("h", "schema_registry:orders-value#after", "schema_registry:orders-value#after.id")],
    )
    assert ids(ontology) == ["dbt:value", "schema_registry:orders-value", "schema_registry:orders-value#before",
                             "schema_registry:orders-value#after", "schema_registry:orders-value#after.id"]
    assert edges(ontology) == {("schema_registry:orders-value#after", "schema_registry:orders-value#after.id")}


def test_relationships_with_unknown_endpoints_are_dropped_with_a_warning():
    ontology, builder = merge(
        dbt_entities=[ent("dbt_1", "orders")],
        dbt_relationships=[rel("dbt_r1", "dbt_1", "dbt_2")],
    )
    assert ontology.relationships == []
    assert any("dbt_r1" in w and "dbt_2" in w for w in builder.warnings)


def test_relationship_that_becomes_a_self_loop_after_merging_is_dropped():
    ontology, _ = merge(
        dbt_entities=[ent("dbt:orders", "orders")],
        flink_entities=[ent("flink:orders", "orders", source="flink")],
        flink_relationships=[rel("x", "flink:orders", "dbt:orders", "references")],
    )
    assert ontology.relationships == []


def test_joins_found_by_two_sources_collapse_but_different_keys_stay_separate():
    ents = lambda p, s: [ent(f"{p}:a", "a", source=s), ent(f"{p}:b", "b", source=s)]
    ontology, _ = merge(
        dbt_entities=ents("dbt", "dbt"),
        dbt_relationships=[rel("j1", "dbt:a", "dbt:b", "joins_to", keys=[["x", "x"]], join_type="inner")],
        flink_entities=ents("flink", "flink"),
        flink_relationships=[
            rel("j2", "flink:a", "flink:b", "joins_to", keys=[["x", "x"]], temporal=False),
            rel("j3", "flink:a", "flink:b", "joins_to", keys=[["y", "z"]], temporal=False),
        ],
    )
    joins = [r for r in ontology.relationships if r.type == "joins_to"]
    assert [r.id for r in joins] == ["j1", "j3"]
    assert joins[0].metadata == {"keys": [["x", "x"]], "join_type": "inner", "temporal": False}


def test_temporal_and_regular_joins_of_the_same_tables_and_keys_stay_separate():
    ontology, _ = merge(
        dbt_entities=[ent("a", "a"), ent("b", "b")],
        dbt_relationships=[rel("regular", "a", "b", "joins_to", keys=[["k", "k"]], temporal=False),
                           rel("temporal", "a", "b", "joins_to", keys=[["k", "k"]], temporal=True)],
    )
    assert [(r.id, r.metadata["temporal"]) for r in ontology.relationships] == [("regular", False), ("temporal", True)]


def test_relationship_ids_stay_unique():
    ontology, _ = merge(
        dbt_entities=[ent("a", "a"), ent("b", "b"), ent("c", "c")],
        dbt_relationships=[rel("same", "a", "b", "references"), rel("same", "b", "c", "references")],
    )
    assert len({r.id for r in ontology.relationships}) == 2


# --- cycles -------------------------------------------------------------------------------

def joins(*pairs):
    names = sorted({n for p in pairs for n in p})
    return dict(
        dbt_entities=[ent(n, n) for n in names],
        dbt_relationships=[rel(f"j{i}", a, b, "joins_to", keys=[["k", "k"]]) for i, (a, b) in enumerate(pairs)],
    )


def test_join_that_closes_a_cycle_is_dropped_and_flagged():
    ontology, builder = merge(**joins(("a", "b"), ("b", "c"), ("c", "a")))
    assert edges(ontology, "joins_to") == {("a", "b"), ("b", "c")}
    (warning,) = [w for w in builder.warnings if "cycle" in w]
    assert "c" in warning and "a" in warning


def test_reverse_join_between_the_same_two_tables_counts_as_a_cycle():
    ontology, builder = merge(**joins(("a", "b"), ("b", "a")))
    assert edges(ontology, "joins_to") == {("a", "b")}
    assert any("cycle" in w for w in builder.warnings)


def test_diamond_shaped_joins_are_not_cycles():
    ontology, builder = merge(**joins(("a", "b"), ("a", "c"), ("b", "d"), ("c", "d")))
    assert len(edges(ontology, "joins_to")) == 4
    assert not any("cycle" in w for w in builder.warnings)


def test_lineage_cycles_are_left_alone():
    ontology, _ = merge(
        dbt_entities=[ent("a", "a"), ent("b", "b")],
        dbt_relationships=[rel("r1", "a", "b", "references"), rel("r2", "b", "a", "references")],
    )
    assert len(edges(ontology, "references")) == 2


# --- Flink metadata -----------------------------------------------------------------------

def test_flink_metadata_for_unknown_entities_is_dropped_with_a_warning():
    ontology, builder = merge(
        dbt_entities=[ent("dbt:orders", "orders")],
        flink_metadata={"flink:ghost": FlinkMetadata("flink:ghost", ["id"])},
    )
    assert ontology.flink_metadata == {}
    assert any("flink:ghost" in w for w in builder.warnings)


def test_table_without_flink_metadata_simply_has_no_entry():
    ontology, _ = merge(dbt_entities=[ent("dbt:orders", "orders")])
    assert ontology.flink_metadata == {}


def temporal_sources(left_event_time, right_event_time, right_pk=("id",)):
    return dict(
        flink_entities=[ent("flink:orders", "orders", source="flink"), ent("flink:customers", "customers", source="flink")],
        flink_relationships=[rel("j", "flink:orders", "flink:customers", "joins_to", keys=[["k", "id"]], temporal=True)],
        flink_metadata={
            "flink:orders": FlinkMetadata("flink:orders", ["id"], left_event_time),
            "flink:customers": FlinkMetadata("flink:customers", list(right_pk), right_event_time),
        },
    )


def test_temporal_join_on_tables_without_event_time_or_key_is_flagged_unsafe():
    _, builder = merge(**temporal_sources(None, None, right_pk=()))
    text = " ".join(builder.warnings)
    assert "temporal" in text and "orders" in text and "customers" in text
    assert len([w for w in builder.warnings if "temporal" in w]) == 3  # left event time, right event time, right key


def test_temporal_join_on_well_formed_tables_is_not_flagged():
    _, builder = merge(**temporal_sources("ts", "ts"))
    assert not [w for w in builder.warnings if "temporal" in w]


# --- whole ontology -----------------------------------------------------------------------

def test_empty_input_gives_an_empty_ontology():
    ontology, builder = merge()
    assert (ontology.entities, ontology.relationships, ontology.flink_metadata) == ([], [], {})
    assert builder.warnings == []


def test_merge_is_deterministic_and_internally_consistent():
    first, _ = merge(**three_sources())
    second, _ = merge(**three_sources())
    assert first == second
    entity_ids = set(ids(first))
    assert len(entity_ids) == len(first.entities)
    assert {r.source_entity_id for r in first.relationships} | {r.target_entity_id for r in first.relationships} <= entity_ids
    assert set(first.flink_metadata) <= entity_ids


def test_builder_can_be_reused_and_warnings_are_per_merge():
    builder = OntologyBuilder()
    builder.merge(dbt_entities=[ent("a", "a")], dbt_relationships=[rel("r", "a", "missing")])
    assert builder.warnings
    builder.merge()
    assert builder.warnings == []


def test_end_to_end_with_the_real_extractors(tmp_path, mocker):
    from streamhouse_ontology.extractors.dbt_extractor import DbtExtractor
    from streamhouse_ontology.extractors.flink_sql_extractor import FlinkSqlExtractor
    from streamhouse_ontology.extractors.schema_registry_extractor import SchemaRegistryExtractor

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
    response.json.return_value = {"schema": json.dumps({"type": "record", "name": "Order",
                                                        "fields": [{"name": "order_id", "type": "long"}]})}
    mocker.patch("requests.get", return_value=response)
    sr_entities, sr_rels = SchemaRegistryExtractor("http://sr").extract("orders-value")

    ontology, builder = merge(
        dbt_entities=dbt_entities, dbt_relationships=dbt_rels,
        flink_entities=flink_entities, flink_relationships=flink_rels, flink_metadata=meta,
        schema_entities=sr_entities, schema_relationships=sr_rels)

    assert ids(ontology)[:2] == ["dbt:orders", "dbt:orders.order_id"]
    assert [e.name for e in ontology.entities if e.type == "EntityType"] == ["orders", "summary", "customers"]
    assert ontology.flink_metadata["dbt:orders"].event_time_column == "ts"
    assert edges(ontology, "joins_to") == {("dbt:orders", "flink:customers")}
    entity_ids = set(ids(ontology))
    assert {r.source_entity_id for r in ontology.relationships} | {r.target_entity_id for r in ontology.relationships} <= entity_ids


# --- Confluent Cloud defaults: event time and watermark of tables that declare none -------------

def _table(entity_id, name, source="dbt"):
    return Entity(id=entity_id, name=name, type="EntityType", description="", source=source)


def _column(entity_id, name, source="dbt"):
    return Entity(id=entity_id, name=name, type="ValueType", description="", source=source)


def test_no_event_time_is_invented_unless_confluent_cloud_defaults_are_requested():
    ontology, _ = merge(dbt_entities=[_table("dbt:a", "a")])
    assert ontology.flink_metadata == {}


def test_confluent_cloud_defaults_give_tables_without_a_watermark_rowtime_and_the_default_strategy():
    from streamhouse_ontology.ontology.models import DEFAULT_WATERMARK, ROWTIME
    metadata = {"flink:b": FlinkMetadata(entity_id="flink:b", primary_key=["id"], changelog_mode="upsert", topic_name="b_topic")}
    ontology, _ = merge(
        dbt_entities=[_table("dbt:a", "a"), _column("dbt:a.x", "x")],
        flink_entities=[_table("flink:b", "b", "flink")], flink_metadata=metadata,
        confluent_cloud_defaults=True,
    )
    a, b = ontology.flink_metadata["dbt:a"], ontology.flink_metadata["flink:b"]
    assert (a.event_time_column, a.watermark_strategy) == (ROWTIME, DEFAULT_WATERMARK) == ("$rowtime", "SOURCE_WATERMARK()")
    assert (b.event_time_column, b.watermark_strategy) == (ROWTIME, DEFAULT_WATERMARK)
    assert (b.primary_key, b.changelog_mode, b.topic_name) == (["id"], "upsert", "b_topic")  # the rest is kept
    assert set(ontology.flink_metadata) == {"dbt:a", "flink:b"}  # columns get no metadata


def test_an_explicit_watermark_is_never_replaced_by_the_default():
    declared = FlinkMetadata(entity_id="flink:b", primary_key=[], event_time_column="ts", watermark_strategy="ts - INTERVAL '5' SECOND")
    ontology, _ = merge(flink_entities=[_table("flink:b", "b", "flink")], flink_metadata={"flink:b": declared},
                        confluent_cloud_defaults=True)
    assert ontology.flink_metadata["flink:b"] == declared


# --- metadata declared in dbt takes priority over the Flink DDL, field by field ------------------------------

def test_dbt_metadata_wins_over_flink_metadata_and_is_kept_when_the_flink_one_is_silent():
    flink = {"flink:orders": FlinkMetadata(entity_id="flink:orders", primary_key=["id"], event_time_column="old_ts",
                                           watermark_strategy="old_ts", changelog_mode="append", topic_name="orders_topic")}
    dbt = {"dbt:orders": FlinkMetadata(entity_id="dbt:orders", primary_key=[], event_time_column="ts",
                                       watermark_strategy="ts - INTERVAL '5' SECOND", changelog_mode="upsert")}
    ontology, _ = merge(dbt_entities=[_table("dbt:orders", "orders")], flink_entities=[_table("flink:orders", "orders", "flink")],
                        flink_metadata=flink, dbt_metadata=dbt)
    (meta,) = ontology.flink_metadata.values()
    assert meta.entity_id == "dbt:orders"
    assert (meta.event_time_column, meta.watermark_strategy, meta.changelog_mode) == ("ts", "ts - INTERVAL '5' SECOND", "upsert")
    assert (meta.primary_key, meta.topic_name) == (["id"], "orders_topic")  # silent in dbt: Flink's is kept


def test_a_default_append_in_dbt_does_not_hide_a_declared_flink_changelog_mode():
    flink = {"flink:t": FlinkMetadata(entity_id="flink:t", primary_key=[], changelog_mode="retract")}
    dbt = {"dbt:t": FlinkMetadata(entity_id="dbt:t", primary_key=[], event_time_column="ts", watermark_strategy="ts")}
    ontology, _ = merge(dbt_entities=[_table("dbt:t", "t")], flink_entities=[_table("flink:t", "t", "flink")],
                        flink_metadata=flink, dbt_metadata=dbt)
    assert ontology.flink_metadata["dbt:t"].changelog_mode == "retract"


def test_dbt_metadata_of_an_unknown_model_is_dropped_with_a_warning():
    ontology, builder = merge(dbt_entities=[_table("dbt:a", "a")],
                              dbt_metadata={"dbt:ghost": FlinkMetadata(entity_id="dbt:ghost", primary_key=[])})
    assert ontology.flink_metadata == {} and any("dbt:ghost" in w for w in builder.warnings)


def test_declared_dbt_watermark_is_not_replaced_by_the_confluent_cloud_default():
    dbt = {"dbt:a": FlinkMetadata(entity_id="dbt:a", primary_key=[], event_time_column="ts", watermark_strategy="ts - INTERVAL '5' SECOND")}
    ontology, _ = merge(dbt_entities=[_table("dbt:a", "a")], dbt_metadata=dbt, confluent_cloud_defaults=True)
    assert ontology.flink_metadata["dbt:a"].event_time_column == "ts"


# --- topic of a Schema Registry table: Confluent Cloud names the subject <topic>-value or <topic>-key --------

def _subject(subject, name):
    return _table(f"schema_registry:{subject}", name, "schema_registry")


def test_a_registry_table_gets_the_part_of_its_subject_before_value_as_topic():
    ontology, _ = merge(schema_entities=[_subject("country_codes-value", "country_codes_value")])
    assert ontology.flink_metadata["schema_registry:country_codes-value"].topic_name == "country_codes"


def test_the_topic_keeps_dots_and_dashes_and_strips_only_the_last_suffix():
    ontology, _ = merge(schema_entities=[_subject("cdc.public.accounts-value", "accounts"),
                                         _subject("my-topic-key", "k"), _subject("a-value-value", "v")])
    topics = {m.entity_id: m.topic_name for m in ontology.flink_metadata.values()}
    assert topics == {"schema_registry:cdc.public.accounts-value": "cdc.public.accounts",
                      "schema_registry:my-topic-key": "my-topic", "schema_registry:a-value-value": "a-value"}


def test_a_subject_that_does_not_follow_the_convention_gives_no_topic():
    ontology, _ = merge(schema_entities=[_subject("com.acme.Order", "Order")])
    assert ontology.flink_metadata == {}


def test_nested_records_and_fields_of_a_registry_subject_get_no_topic():
    nested = _table("schema_registry:orders-value#address", "address", "schema_registry")
    ontology, _ = merge(schema_entities=[_subject("orders-value", "orders"), nested,
                                         _column("schema_registry:orders-value.id", "id", "schema_registry")])
    assert set(ontology.flink_metadata) == {"schema_registry:orders-value"}


def test_dbt_and_flink_topics_win_over_the_one_derived_from_the_subject():
    flink = {"flink:orders": FlinkMetadata(entity_id="flink:orders", primary_key=[], topic_name="orders_topic")}
    ontology, _ = merge(flink_entities=[_table("flink:orders", "orders", "flink")], flink_metadata=flink,
                        schema_entities=[_subject("orders-value", "orders")])
    assert ontology.flink_metadata["flink:orders"].topic_name == "orders_topic"
    dbt = {"dbt:orders": FlinkMetadata(entity_id="dbt:orders", primary_key=[], topic_name="orders")}
    ontology, _ = merge(dbt_entities=[_table("dbt:orders", "orders")], dbt_metadata=dbt,
                        schema_entities=[_subject("orders_v2-value", "orders")])
    assert ontology.flink_metadata["dbt:orders"].topic_name == "orders"


def test_the_registry_topic_fills_a_table_whose_other_sources_declare_none():
    ontology, _ = merge(dbt_entities=[_table("dbt:orders", "orders")], schema_entities=[_subject("orders_topic-value", "orders")])
    assert ontology.flink_metadata["dbt:orders"].topic_name == "orders_topic"


# --- cluster table name (physical name) ----------------------------------------------------------------------

def test_the_table_name_is_none_unless_declared():
    assert FlinkMetadata(entity_id="x", primary_key=[]).table_name is None


def test_dbt_table_name_wins_and_the_flink_one_fills_the_gap():
    flink = {"flink:t": FlinkMetadata(entity_id="flink:t", primary_key=[], table_name="flink_name")}
    dbt = {"dbt:t": FlinkMetadata(entity_id="dbt:t", primary_key=[], table_name="cdc.public.t")}
    ontology, _ = merge(dbt_entities=[_table("dbt:t", "t")], flink_entities=[_table("flink:t", "t", "flink")],
                        flink_metadata=flink, dbt_metadata=dbt)
    assert ontology.flink_metadata["dbt:t"].table_name == "cdc.public.t"
    ontology, _ = merge(dbt_entities=[_table("dbt:t", "t")], flink_entities=[_table("flink:t", "t", "flink")],
                        flink_metadata=flink, dbt_metadata={"dbt:t": FlinkMetadata(entity_id="dbt:t", primary_key=[])})
    assert ontology.flink_metadata["dbt:t"].table_name == "flink_name"


def test_on_confluent_cloud_a_table_without_a_declared_name_is_named_like_its_topic():
    ontology, _ = merge(schema_entities=[_subject("country_codes-value", "country_codes_value")], confluent_cloud_defaults=True)
    meta = ontology.flink_metadata["schema_registry:country_codes-value"]
    assert (meta.topic_name, meta.table_name) == ("country_codes", "country_codes")


def test_a_declared_table_name_is_not_replaced_by_the_topic_on_confluent_cloud():
    dbt = {"dbt:t": FlinkMetadata(entity_id="dbt:t", primary_key=[], topic_name="other", table_name="cdc.public.t")}
    ontology, _ = merge(dbt_entities=[_table("dbt:t", "t")], dbt_metadata=dbt, confluent_cloud_defaults=True)
    assert ontology.flink_metadata["dbt:t"].table_name == "cdc.public.t"


def test_the_topic_alone_gives_no_table_name_without_the_confluent_cloud_option():
    ontology, _ = merge(schema_entities=[_subject("country_codes-value", "country_codes_value")])
    assert ontology.flink_metadata["schema_registry:country_codes-value"].table_name is None
