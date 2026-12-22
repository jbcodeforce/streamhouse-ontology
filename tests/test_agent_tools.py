import json

import pytest

from streamhouse_ontology.agent.tools import AgentTools
from streamhouse_ontology.extractors.flink_sql_extractor import FlinkSqlExtractor
from streamhouse_ontology.ontology.models import Entity, FlinkMetadata, Ontology, Relationship
from streamhouse_ontology.storage.queries import StorageLayer

def jsonable(result):
    """Tool results must survive json.dumps: agents receive them as JSON."""
    json.dumps(result)
    return result


# --- list_concepts ------------------------------------------------------------------------

def test_list_concepts_returns_table_names_sorted_without_columns(tools):
    names = jsonable(tools.list_concepts())
    assert {"orders", "customers", "regions", "rates", "products", "enriched"} <= set(names)
    assert names == sorted(names, key=str.lower)
    assert "order_id" not in names


def test_list_concepts_can_include_columns(tools):
    names = tools.list_concepts(include_fields=True)
    assert "order_id" in names and "orders" in names
    assert len(names) == len(set(names))


# --- describe_concept ---------------------------------------------------------------------

def test_describe_a_table_gives_columns_keys_event_time_and_streaming_semantics(tools):
    d = jsonable(tools.describe_concept("orders"))

    assert (d["found"], d["kind"], d["id"], d["source"]) == (True, "table", "flink:orders", "flink")
    assert d["description"] == "Customer orders"
    assert d["primary_key"] == ["order_id"]
    assert d["event_time_column"] == "ts"
    assert d["watermark_strategy"] == "ts - INTERVAL '5' SECOND"
    assert (d["changelog_mode"], d["topic"]) == ("append", "orders_topic")
    assert d["temporal_join_safe"] is True
    assert [c["name"] for c in d["columns"]] == ["order_id", "customer_id", "currency", "amount", "ts"]
    amount = d["columns"][3]
    assert (amount["flink_type"], amount["description"], amount["id"]) == ("DECIMAL(10, 2)", "Order total", "flink:orders.amount")


def test_describe_lists_joins_in_both_directions_with_keys_from_this_tables_point_of_view(tools):
    orders = tools.describe_concept("orders")
    outgoing = [j for j in orders["joins"] if j["table"] == "customers"]
    assert {(j["direction"], j["temporal"]) for j in outgoing} == {("outgoing", False), ("outgoing", True)}
    assert outgoing[0]["keys"] == [["customer_id", "customer_id"]] and outgoing[0]["join_type"] == "inner"

    regions = tools.describe_concept("regions")
    (incoming,) = regions["joins"]
    assert (incoming["table"], incoming["direction"], incoming["keys"]) == ("customers", "incoming", [["region_id", "region_id"]])


def test_describe_lists_lineage(tools):
    assert {"enriched", "enriched_temporal", "priced", "bad_temporal"} <= set(tools.describe_concept("orders")["downstream"])
    assert set(tools.describe_concept("enriched")["upstream"]) == {"orders", "customers"}


def test_table_without_event_time_or_key_is_not_temporal_join_safe(tools):
    d = tools.describe_concept("products")
    assert d["temporal_join_safe"] is False and d["event_time_column"] is None and d["primary_key"] == []


def test_table_without_flink_metadata_is_described_as_unsafe_with_unknown_semantics(tools):
    d = tools.describe_concept("enriched")  # a CTAS/INSERT sink: no DDL seen
    assert d["found"] is True and d["temporal_join_safe"] is False
    assert (d["primary_key"], d["event_time_column"], d["changelog_mode"], d["topic"]) == ([], None, None, None)


def test_describe_is_case_insensitive(tools):
    assert tools.describe_concept("ORDERS")["id"] == "flink:orders"


def test_describing_a_column_name_lists_every_table_that_has_it(tools):
    d = jsonable(tools.describe_concept("customer_id"))
    assert (d["found"], d["kind"]) == (True, "column")
    assert sorted(m["table"] for m in d["matches"]) == ["customers", "orders"]
    assert {m["id"] for m in d["matches"]} == {"flink:customers.customer_id", "flink:orders.customer_id"}


def test_describing_an_unknown_name_suggests_close_ones(tools):
    d = jsonable(tools.describe_concept("ordres"))
    assert d["found"] is False and "orders" in d["did_you_mean"]


# --- find_join_path -----------------------------------------------------------------------

def test_direct_join_path_has_keys_and_a_ready_from_clause(tools):
    p = jsonable(tools.find_join_path("orders", "customers"))
    assert (p["found"], p["safe"], p["path"]) == (True, True, ["orders", "customers"])
    (hop,) = p["hops"]
    assert (hop["from"], hop["to"], hop["keys"], hop["temporal"]) == ("orders", "customers", [["customer_id", "customer_id"]], False)
    assert p["from_clause"] == ("FROM `orders`\n"
                                "  JOIN `customers` ON `orders`.`customer_id` = `customers`.`customer_id`")


def test_regular_joins_are_preferred_and_the_temporal_variant_is_listed_as_an_alternative(tools):
    (hop,) = tools.find_join_path("orders", "customers")["hops"]
    assert [a["temporal"] for a in hop["alternatives"]] == [True]


def test_join_path_walks_joins_against_their_stored_direction_with_keys_swapped(tools):
    p = tools.find_join_path("regions", "customers")
    (hop,) = p["hops"]
    assert (hop["from"], hop["to"], hop["keys"]) == ("regions", "customers", [["region_id", "region_id"]])
    assert p["from_clause"].startswith("FROM `regions`")


def test_join_path_over_several_tables(tools):
    p = tools.find_join_path("orders", "regions")
    assert p["path"] == ["orders", "customers", "regions"]
    assert p["from_clause"] == ("FROM `orders`\n"
                                "  JOIN `customers` ON `orders`.`customer_id` = `customers`.`customer_id`\n"
                                "  JOIN `regions` ON `customers`.`region_id` = `regions`.`region_id`")


def test_safe_temporal_join_generates_for_system_time_as_of(tools):
    p = tools.find_join_path("orders", "rates")
    assert p["safe"] is True and p["hops"][0]["temporal"] is True
    assert p["from_clause"] == ("FROM `orders`\n"
                                "  JOIN `rates` FOR SYSTEM_TIME AS OF `orders`.`ts` ON `orders`.`currency` = `rates`.`currency`")


def test_unsafe_temporal_join_is_reported_and_no_sql_is_generated(tools):
    p = jsonable(tools.find_join_path("orders", "products"))
    assert (p["found"], p["safe"], p["from_clause"]) == (True, False, None)
    text = " ".join(p["problems"])
    assert "products" in text and "event time" in text and "primary key" in text
    assert p["hops"][0]["problems"]


def test_temporal_join_against_its_direction_is_unsafe(tools):
    p = tools.find_join_path("rates", "orders")
    assert p["safe"] is False and p["from_clause"] is None
    assert any("only valid from orders to rates" in problem for problem in p["problems"])


def test_unreachable_tables_have_no_path(tools):
    p = jsonable(tools.find_join_path("orders", "islands"))
    assert p["found"] is False and "no join path" in p["reason"]


def test_join_path_to_unknown_table_suggests_close_names(tools):
    p = tools.find_join_path("orders", "custmers")
    assert p["found"] is False and "custmers" in p["error"] and "customers" in p["did_you_mean"]


def test_join_path_from_a_table_to_itself_is_trivial(tools):
    assert tools.find_join_path("orders", "ORDERS") == {
        "found": True, "safe": True, "path": ["orders"], "hops": [], "problems": [], "from_clause": "FROM `orders`"}


def test_generated_from_clauses_pass_the_validator_cleanly(tools):
    ontology = tools.store.load_ontology()
    from streamhouse_ontology.agent.validator import validate_flink_sql

    for a, b in (("orders", "customers"), ("orders", "regions"), ("orders", "rates"), ("regions", "customers")):
        clause = tools.find_join_path(a, b)["from_clause"]
        result = validate_flink_sql(f"SELECT 1 {clause}", ontology)
        assert result["valid"] and result["warnings"] == [], (a, b, result)


# --- search_semantic ----------------------------------------------------------------------

def test_search_returns_scored_hits_and_names_the_table_of_columns(tools):
    hits = jsonable(tools.search_semantic("customer id", limit=2))
    assert len(hits) == 2
    assert {h["name"] for h in hits} == {"customer_id"}
    assert sorted(h["table"] for h in hits) == ["customers", "orders"]
    assert hits[0]["score"] >= hits[1]["score"] and hits[0]["score"] == pytest.approx(1.0, abs=1e-6)


def test_search_finds_a_table_by_its_embedded_text(tools):
    (top,) = tools.search_semantic("orders: Customer orders", limit=1)
    assert (top["id"], top["type"], top["description"]) == ("flink:orders", "EntityType", "Customer orders")
    assert "table" not in top


def test_search_without_an_embedding_pipeline_fails_clearly(db_conn):
    with pytest.raises(RuntimeError, match="EmbeddingPipeline"):
        AgentTools(StorageLayer(db_conn)).search_semantic("anything")


# --- get_table_ddl ------------------------------------------------------------------------

def test_ddl_of_a_table_with_key_watermark_comments_and_a_topic_of_its_own(tools):
    r = jsonable(tools.get_table_ddl("orders"))
    assert r["found"] is True and r["warnings"] == []
    assert r["ddl"] == (
        "-- Kafka topic: orders_topic\n"
        "CREATE TABLE `orders` (\n"
        "  `order_id` INT,\n"
        "  `customer_id` INT,\n"
        "  `currency` STRING,\n"
        "  `amount` DECIMAL(10, 2) COMMENT 'Order total',\n"
        "  `ts` TIMESTAMP(3),\n"
        "  PRIMARY KEY (`order_id`) NOT ENFORCED,\n"
        "  WATERMARK FOR `ts` AS ts - INTERVAL '5' SECOND\n"
        ") COMMENT 'Customer orders';")


def test_ddl_of_an_upsert_table_has_a_with_clause(tools):
    assert tools.get_table_ddl("customers")["ddl"].endswith(
        ") COMMENT 'Customer dimension'\nWITH (\n  'changelog.mode' = 'upsert'\n);")


def test_generated_ddl_reads_back_to_the_same_columns_and_metadata(tools):
    for name in ("orders", "customers", "rates", "products", "regions"):
        ddl = tools.get_table_ddl(name)["ddl"]
        entities, relationships, meta = FlinkSqlExtractor().extract(ddl)
        original = tools.describe_concept(name)
        (m,) = meta.values()
        assert (m.primary_key, m.event_time_column, m.changelog_mode) == (
            original["primary_key"], original["event_time_column"], original["changelog_mode"]), name
        assert [r.metadata["flink_type"] for r in relationships if r.type == "has_field"] == [
            c["flink_type"] for c in original["columns"]], name


def test_ddl_of_a_table_without_columns_is_none_with_a_warning(tools):
    r = tools.get_table_ddl("enriched")
    assert r["found"] is True and r["ddl"] is None and "no columns" in r["warnings"][0]


def test_ddl_of_an_unknown_table(tools):
    r = jsonable(tools.get_table_ddl("ordres"))
    assert r["found"] is False and "orders" in r["did_you_mean"]


def store_with(db_conn, entities, relationships, metadata=None):
    store = StorageLayer(db_conn)
    store.persist_ontology(Ontology(entities, relationships, metadata or {}))
    return AgentTools(store)


def table_ontology(columns, description="", table="t"):
    """A table entity `t` with (name, flink_type|None, description) columns."""
    entities = [Entity("t", table, "EntityType", description, "dbt")]
    relationships = []
    for i, (name, flink_type, doc) in enumerate(columns):
        entities.append(Entity(f"t.{i}", name, "ValueType", doc, "dbt"))
        relationships.append(Relationship(f"r{i}", "t", f"t.{i}", "has_field", {"flink_type": flink_type} if flink_type else {}))
    return entities, relationships


def test_column_of_unknown_type_is_declared_string_with_a_warning(db_conn):
    tools = store_with(db_conn, *table_ontology([("a", "INT", ""), ("b", None, "")]))
    r = tools.get_table_ddl("t")
    assert "`b` STRING" in r["ddl"]
    assert any("'b'" in w and "STRING" in w for w in r["warnings"])


def test_rowtime_is_declared_as_a_metadata_column_so_the_watermark_is_valid(db_conn):
    entities, relationships = table_ontology([("id", "INT", ""), ("$rowtime", "TIMESTAMP_LTZ(3)", "")])
    meta = {"t": FlinkMetadata("t", ["id"], "$rowtime", "`$rowtime` - INTERVAL '0.000' SECOND", "upsert", "t")}
    ddl = store_with(db_conn, entities, relationships, meta).get_table_ddl("t")["ddl"]
    assert "  `$rowtime` TIMESTAMP_LTZ(3) NOT NULL METADATA VIRTUAL," in ddl
    assert "WATERMARK FOR `$rowtime` AS `$rowtime` - INTERVAL '0.000' SECOND" in ddl


def test_quotes_in_comments_and_backticks_in_names_are_escaped(db_conn):
    tools = store_with(db_conn, *table_ontology([("we`ird", "INT", "it's a\nname")], description="Bob's table"))
    ddl = tools.get_table_ddl("t")["ddl"]
    assert "`we``ird` INT COMMENT 'it''s a name'" in ddl
    assert ") COMMENT 'Bob''s table';" in ddl


def test_watermark_without_an_expression_uses_the_column_itself(db_conn):
    entities, relationships = table_ontology([("ts", "TIMESTAMP(3)", "")])
    ddl = store_with(db_conn, entities, relationships, {"t": FlinkMetadata("t", [], "ts")}).get_table_ddl("t")["ddl"]
    assert "WATERMARK FOR `ts` AS `ts`" in ddl


# --- validate_flink_sql -------------------------------------------------------------------

def test_validate_uses_the_stored_ontology(tools):
    ok = jsonable(tools.validate_flink_sql("SELECT o.order_id FROM orders o"))
    assert ok["valid"] is True and ok["checked"]["ontology"] is True
    result = tools.validate_flink_sql("SELECT o.discount FROM orders o JOIN shipments s ON o.order_id = s.id")
    assert any("shipments" in w for w in result["warnings"]) and any("discount" in w for w in result["warnings"])


def test_validate_reports_syntax_errors(tools):
    assert tools.validate_flink_sql("SELECT FROM WHERE (((")["valid"] is False


def test_validate_runs_the_configured_cluster_check(db_conn):
    tools = AgentTools(StorageLayer(db_conn), explain=lambda sql: ["no such table"])
    result = tools.validate_flink_sql("SELECT 1")
    assert result["valid"] is False and result["errors"] == ["no such table"]


def test_ddl_of_a_table_on_the_confluent_cloud_default_watermark_declares_rowtime(db_conn):
    from streamhouse_ontology.extractors.flink_sql_extractor import FlinkSqlExtractor
    from streamhouse_ontology.ontology.builder import OntologyBuilder
    entities, relationships, meta = FlinkSqlExtractor().extract("CREATE TABLE t (id INT, name STRING);")
    store = StorageLayer(db_conn)
    store.persist_ontology(OntologyBuilder().merge(flink_entities=entities, flink_relationships=relationships,
                                                   flink_metadata=meta, confluent_cloud_defaults=True))
    ddl = AgentTools(store).get_table_ddl("t")["ddl"]
    assert "`$rowtime` TIMESTAMP_LTZ(3) NOT NULL METADATA VIRTUAL" in ddl
    assert "WATERMARK FOR `$rowtime` AS SOURCE_WATERMARK()" in ddl
    assert ddl.count("`$rowtime`") == 2  # declared once, used once
