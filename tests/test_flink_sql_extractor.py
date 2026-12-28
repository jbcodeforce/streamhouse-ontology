import logging

import pytest

from streamhouse_ontology.extractors.flink_sql_extractor import FlinkSqlExtractor


def extract(sql):
    return FlinkSqlExtractor().extract(sql)


def fid(table):
    """Entity id the extractor gives a table."""
    return f"flink:{table}"


def rels(relationships, type_):
    return [r for r in relationships if r.type == type_]


def entity(entities, entity_id):
    return next(e for e in entities if e.id == entity_id)


def field_types(sql, table="t"):
    """{column: data_type} from the has_field edges of one table."""
    _, relationships, _ = extract(sql)
    return {r.target_entity_id.split(".", 1)[1]: r.metadata["data_type"]
            for r in rels(relationships, "has_field") if r.source_entity_id == fid(table)}


PLAN_SQL = """
CREATE TABLE orders (
    order_id INT PRIMARY KEY,
    customer_id INT,
    order_time TIMESTAMP(3),
    WATERMARK FOR order_time AS order_time - INTERVAL '5' SECOND
) WITH ('topic' = 'orders');

CREATE TABLE order_summary AS
SELECT o.order_id, c.email
FROM orders o
JOIN customers c ON o.customer_id = c.customer_id;
"""


# --- entities -----------------------------------------------------------------------------

def test_tables_and_columns_become_entities_with_has_field_edges():
    entities, relationships, _ = extract(PLAN_SQL)

    orders = entity(entities, fid("orders"))
    assert (orders.name, orders.type, orders.source) == ("orders", "EntityType", "flink")
    order_id = entity(entities, "flink:orders.order_id")
    assert (order_id.name, order_id.type, order_id.source) == ("order_id", "ValueType", "flink")
    assert any(r.type == "has_field" and r.source_entity_id == fid("orders")
               and r.target_entity_id == order_id.id for r in relationships)


def test_tables_only_referenced_get_an_entity_without_columns():
    entities, _, _ = extract(PLAN_SQL)
    customers = entity(entities, fid("customers"))
    assert (customers.type, customers.description, customers.source) == ("EntityType", "", "flink")
    assert not [e for e in entities if e.id.startswith("flink:customers.")]
    assert entity(entities, fid("order_summary"))  # the CTAS sink too


def test_comments_become_descriptions():
    sql = """CREATE TABLE t (
        id INT NOT NULL COMMENT 'the key',
        ts TIMESTAMP(3) COMMENT 'event time',
        other INT
    ) COMMENT 'my table' WITH ('topic'='t')"""
    entities, _, _ = extract(sql)
    assert entity(entities, fid("t")).description == "my table"
    assert entity(entities, "flink:t.id").description == "the key"
    assert entity(entities, "flink:t.other").description == ""


def test_same_table_in_different_case_is_one_entity_named_as_first_seen():
    sql = "CREATE TABLE Orders (a INT);\nINSERT INTO sink SELECT * FROM orders"
    entities, relationships, _ = extract(sql)
    assert [e.name for e in entities if e.type == "EntityType"] == ["Orders", "sink"]
    assert ("flink:sink", "flink:orders") in {(r.source_entity_id, r.target_entity_id) for r in relationships}


def test_every_relationship_endpoint_and_metadata_key_is_an_entity_id():
    for sql in (PLAN_SQL, "INSERT INTO sink SELECT o.id FROM a o JOIN b c ON o.k = c.k"):
        entities, relationships, meta = extract(sql)
        ids = {e.id for e in entities}
        assert len(ids) == len(entities)
        assert {r.source_entity_id for r in relationships} | {r.target_entity_id for r in relationships} <= ids
        assert set(meta) <= ids
        assert all(m.entity_id == key for key, m in meta.items())


# --- data types ---------------------------------------------------------------------------

@pytest.mark.parametrize(
    "declared",
    [
        "INT", "TIMESTAMP(3)", "TIMESTAMP_LTZ(3)", "DECIMAL(10, 2)", "VARCHAR(20)", "STRING",
        "MAP<STRING, INT>", "ROW<id BIGINT, tags ARRAY<STRING>>", "TIMESTAMP(3) WITH LOCAL TIME ZONE",
        "ARRAY<ROW<a INT NOT NULL, b STRING>>",
    ],
)
def test_data_types_are_kept_exactly_as_written(declared):
    assert field_types(f"CREATE TABLE t (c {declared}) WITH ('topic'='t')") == {"c": declared}


def test_type_ends_at_constraints_commas_and_table_level_clauses():
    sql = """CREATE TABLE t (
        a INT NOT NULL,
        b TIMESTAMP(3) COMMENT 'x',
        c INT PRIMARY KEY,
        d STRING,
        PRIMARY KEY (a) NOT ENFORCED,
        WATERMARK FOR b AS b - INTERVAL '1' SECOND
    ) WITH ('topic'='t')"""
    assert field_types(sql) == {"a": "INT", "b": "TIMESTAMP(3)", "c": "INT", "d": "STRING"}


def test_multiline_row_type_is_collapsed_to_one_line():
    sql = """CREATE TABLE t (
        items ARRAY<ROW<
            product_id BIGINT,
            quantity INT>>,
        PRIMARY KEY (items) not enforced)"""
    assert field_types(sql) == {"items": "ARRAY<ROW<product_id BIGINT, quantity INT>>"}


def test_metadata_and_computed_columns():
    sql = """CREATE TABLE t (
        a INT, doubled AS a * 2,
        `$rowtime` TIMESTAMP_LTZ(3) NOT NULL METADATA VIRTUAL
    )"""
    assert field_types(sql) == {"a": "INT", "doubled": None, "$rowtime": "TIMESTAMP_LTZ(3)"}


# --- Flink metadata -----------------------------------------------------------------------

def test_finds_joins_and_event_time_metadata():
    _, relationships, meta = extract(PLAN_SQL)

    assert any(r.type == "joins_to" and r.target_entity_id == fid("customers") for r in relationships)
    m = meta[fid("orders")]
    assert m.event_time_column == "order_time"
    assert m.watermark_strategy == "order_time - INTERVAL '5' SECOND"
    assert m.topic_name == "orders"
    assert m.primary_key == ["order_id"]
    assert m.entity_id == fid("orders")


def test_table_level_composite_primary_key():
    _, _, meta = extract("CREATE TABLE t (a INT, b INT, PRIMARY KEY (a, b) NOT ENFORCED) WITH ('topic'='t')")
    assert meta[fid("t")].primary_key == ["a", "b"]


def test_table_without_watermark_has_no_event_time():
    _, _, meta = extract("CREATE TABLE t (a INT) WITH ('topic'='t')")
    assert meta[fid("t")].event_time_column is None
    assert meta[fid("t")].watermark_strategy is None
    assert meta[fid("t")].primary_key == []


def test_changelog_mode_from_option_connector_and_default():
    sql = """
    CREATE TABLE a (x INT) WITH ('changelog.mode'='upsert');
    CREATE TABLE b (x INT) WITH ('connector'='upsert-kafka', 'topic'='b');
    CREATE TABLE c (x INT) WITH ('changelog.mode'='retract');
    CREATE TABLE d (x INT) WITH ('topic'='d');
    """
    _, _, meta = extract(sql)
    assert [meta[fid(n)].changelog_mode for n in "abcd"] == ["upsert", "upsert", "retract", "append"]


def test_unknown_changelog_mode_warns_and_defaults_to_append(caplog):
    with caplog.at_level(logging.WARNING):
        _, _, meta = extract("CREATE TABLE t (x INT) WITH ('changelog.mode'='bogus')")
    assert meta[fid("t")].changelog_mode == "append"
    assert "bogus" in caplog.text


def test_topic_falls_back_to_table_name_only_for_confluent_or_unspecified_connector():
    sql = """
    CREATE TABLE cc (x INT);
    CREATE TABLE conf (x INT) WITH ('connector'='confluent');
    CREATE TABLE other (x INT) WITH ('connector'='filesystem');
    """
    _, _, meta = extract(sql)
    assert (meta[fid("cc")].topic_name, meta[fid("conf")].topic_name, meta[fid("other")].topic_name) == (
        "cc", "conf", None)


def test_qualified_quoted_names_and_if_not_exists():
    entities, _, meta = extract("CREATE TABLE IF NOT EXISTS `cat`.`db`.`Orders` (x INT) WITH ('topic'='o')")
    assert list(meta) == [fid("orders")]
    assert entity(entities, fid("orders")).name == "Orders"


def test_confluent_show_create_table_output_is_understood():
    sql = """CREATE TABLE `env`.`cluster`.`orders` (
      `order_id` INT NOT NULL,
      `$rowtime` TIMESTAMP_LTZ(3) NOT NULL METADATA VIRTUAL,
      PRIMARY KEY (`order_id`) NOT ENFORCED,
      WATERMARK FOR `$rowtime` AS `$rowtime` - INTERVAL '0.000' SECOND
    ) DISTRIBUTED BY HASH(`order_id`) INTO 6 BUCKETS
    WITH ('changelog.mode' = 'upsert', 'kafka.retention.time' = '7 d')"""
    entities, _, meta = extract(sql)
    m = meta[fid("orders")]
    assert (m.primary_key, m.event_time_column, m.changelog_mode, m.topic_name) == (
        ["order_id"], "$rowtime", "upsert", "orders")
    assert entity(entities, "flink:orders.$rowtime")


def test_debezium_style_table_with_row_columns():
    sql = """CREATE TABLE orders_cdc (
      `before` ROW<id BIGINT, status STRING>,
      `after` ROW<id BIGINT, status STRING>,
      op STRING,
      ts_ms TIMESTAMP(3),
      WATERMARK FOR ts_ms AS ts_ms - INTERVAL '5' SECOND
    ) WITH ('topic' = 'orders_cdc')"""
    entities, _, meta = extract(sql)
    assert meta[fid("orders_cdc")].event_time_column == "ts_ms"
    assert len([e for e in entities if e.type == "ValueType"]) == 4


def test_distributed_by_variants_are_ignored():
    sql = """
    CREATE TABLE a (x INT, PRIMARY KEY (x) not enforced) distributed  BY (x) into 2 buckets;
    CREATE TABLE b (x INT) DISTRIBUTED INTO 3 BUCKETS WITH ('topic'='b');
    CREATE TABLE c (x INT) DISTRIBUTED BY HASH(x) INTO 1 BUCKET;
    """
    _, _, meta = extract(sql)
    assert set(meta) == {fid("a"), fid("b"), fid("c")}
    assert meta[fid("a")].primary_key == ["x"]


def test_redefined_table_warns_and_keeps_only_the_last_definition(caplog):
    sql = """CREATE TABLE t (a INT, old INT) WITH ('topic'='t');
    CREATE TABLE t (a INT, ts TIMESTAMP(3), WATERMARK FOR ts AS ts - INTERVAL '1' SECOND) WITH ('topic'='t')"""
    with caplog.at_level(logging.WARNING):
        entities, relationships, meta = extract(sql)
    assert meta[fid("t")].event_time_column == "ts"
    assert "more than once" in caplog.text
    assert sorted(e.name for e in entities if e.type == "ValueType") == ["a", "ts"]
    assert len(rels(relationships, "has_field")) == 2


# --- joins and lineage --------------------------------------------------------------------

def test_join_relationship_is_left_to_right_with_keys_and_statement():
    _, relationships, _ = extract(PLAN_SQL)
    (join,) = rels(relationships, "joins_to")
    assert (join.source_entity_id, join.target_entity_id) == (fid("orders"), fid("customers"))
    assert join.metadata == {"statement": "order_summary", "join_type": "inner",
                             "keys": [["customer_id", "customer_id"]], "temporal": False}


def test_sink_references_its_upstream_tables():
    _, relationships, _ = extract(PLAN_SQL)
    refs = {(r.source_entity_id, r.target_entity_id) for r in rels(relationships, "references")}
    assert refs == {(fid("order_summary"), fid("orders")), (fid("order_summary"), fid("customers"))}


def test_insert_into_select_joins_and_lineage():
    sql = "INSERT INTO sink SELECT o.id, c.email FROM orders o LEFT JOIN customers c ON o.cid = c.id"
    _, relationships, _ = extract(sql)
    (join,) = rels(relationships, "joins_to")
    assert (join.source_entity_id, join.target_entity_id, join.metadata["join_type"]) == (
        fid("orders"), fid("customers"), "left")
    assert {(r.source_entity_id, r.target_entity_id) for r in rels(relationships, "references")} == {
        (fid("sink"), fid("orders")), (fid("sink"), fid("customers"))}


def test_create_view_as_select():
    _, relationships, _ = extract("CREATE VIEW v AS SELECT 1 FROM orders o JOIN customers c ON o.k = c.k")
    assert len(rels(relationships, "joins_to")) == 1


def test_temporal_join_is_flagged():
    sql = ("INSERT INTO sink SELECT o.id FROM orders o "
           "JOIN customers FOR SYSTEM_TIME AS OF o.order_time AS c ON o.cid = c.id")
    _, relationships, _ = extract(sql)
    assert rels(relationships, "joins_to")[0].metadata["temporal"] is True


def test_ctas_with_its_own_schema_yields_metadata_and_joins():
    sql = """CREATE TABLE enriched (
        ts TIMESTAMP(3),
        WATERMARK FOR ts AS ts - INTERVAL '1' SECOND
    ) WITH ('topic'='enriched') AS SELECT o.ts, c.email FROM orders o JOIN customers c ON o.k = c.k"""
    _, relationships, meta = extract(sql)
    assert meta[fid("enriched")].event_time_column == "ts"
    assert len(rels(relationships, "joins_to")) == 1


def test_lowercase_ctas_with_distributed_by_without_space_and_changelog_mode():
    sql = """create table d04_order_product_join (
        order_id INT,
        customer_name VARCHAR,
        primary key(order_id) not enforced
    ) distributed by(order_id) into 1 buckets
    WITH (
       'changelog.mode' = 'upsert',
       'key.format' = 'avro-registry'
    )
    as select o.id as order_id, p.product_name
    from d04_orders o
    join d04_products p on o.product_id = p.id;"""
    _, relationships, meta = extract(sql)

    assert meta[fid("d04_order_product_join")].primary_key == ["order_id"]
    assert meta[fid("d04_order_product_join")].changelog_mode == "upsert"
    (join,) = rels(relationships, "joins_to")
    assert (join.source_entity_id, join.target_entity_id) == (fid("d04_orders"), fid("d04_products"))
    assert join.metadata["keys"] == [["product_id", "id"]]


# --- robustness ---------------------------------------------------------------------------

def test_bad_statement_is_skipped_with_warning_and_others_still_processed(caplog):
    sql = "CREATE TABLE broken ( ;\nCREATE TABLE ok (x INT) WITH ('topic'='ok');"
    with caplog.at_level(logging.WARNING):
        entities, _, meta = extract(sql)
    assert list(meta) == [fid("ok")]
    assert [e.name for e in entities if e.type == "EntityType"] == ["ok"]
    assert "broken" in caplog.text


def test_statements_that_are_not_ddl_or_dml_are_ignored(caplog):
    sql = "SET 'execution.runtime-mode' = 'streaming';\nSELECT * FROM orders;\nSHOW TABLES;"
    with caplog.at_level(logging.WARNING):
        assert extract(sql) == ([], [], {})


def test_ids_are_unique_and_output_is_deterministic():
    sql = PLAN_SQL + PLAN_SQL
    entities, relationships, _ = extract(sql)
    assert len({r.id for r in relationships}) == len(relationships)
    assert len({e.id for e in entities}) == len(entities)
    assert (entities, relationships) == extract(sql)[:2]


def test_empty_input():
    assert extract("") == ([], [], {})


def test_topic_fallback_keeps_the_table_name_case():
    _, _, meta = extract("CREATE TABLE `Orders` (x INT)")
    assert meta[fid("orders")].topic_name == "Orders"


def test_has_field_metadata_carries_the_flink_sql_type_under_data_type_and_flink_type():
    _, relationships, _ = extract("CREATE TABLE t (a TIMESTAMP(3), b ROW<x INT>)")
    metadata = {r.target_entity_id: r.metadata for r in rels(relationships, "has_field")}
    assert metadata["flink:t.a"] == {"data_type": "TIMESTAMP(3)", "flink_type": "TIMESTAMP(3)"}
    assert metadata["flink:t.b"]["flink_type"] == "ROW<x INT>"


def test_entities_carry_an_iri():
    entities, _, _ = extract("CREATE TABLE orders (order_id BIGINT, amount INT);")
    assert entity(entities, "flink:orders").iri == "flink:orders"
    assert entity(entities, "flink:orders.amount").iri == "flink:orders.amount"


def test_iri_keeps_the_catalog_and_database_of_a_qualified_name():
    entities, _, _ = extract("CREATE TABLE cat.db.orders (order_id BIGINT);")
    assert entity(entities, "flink:orders").iri == "flink:cat.db.orders"
    assert entity(entities, "flink:orders.order_id").iri == "flink:cat.db.orders.order_id"
