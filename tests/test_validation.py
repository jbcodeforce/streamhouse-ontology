import json

import pytest

from streamhouse_ontology.agent.validator import validate_flink_sql
from streamhouse_ontology.extractors.flink_sql_extractor import FlinkSqlExtractor
from streamhouse_ontology.ontology.builder import OntologyBuilder

SCRIPT = """
CREATE TABLE orders (
  order_id INT, customer_id INT, amount DOUBLE, ts TIMESTAMP(3),
  PRIMARY KEY (order_id) NOT ENFORCED,
  WATERMARK FOR ts AS ts - INTERVAL '5' SECOND
) WITH ('topic' = 'orders');
CREATE TABLE customers (
  customer_id INT, email STRING, ts TIMESTAMP(3),
  PRIMARY KEY (customer_id) NOT ENFORCED,
  WATERMARK FOR ts AS ts - INTERVAL '5' SECOND
) WITH ('topic' = 'customers');
CREATE TABLE products (product_id INT, name STRING) WITH ('topic' = 'products');
INSERT INTO enriched SELECT o.order_id, c.email FROM orders o JOIN customers c ON o.customer_id = c.customer_id;
"""


@pytest.fixture(scope="module")
def ontology():
    entities, relationships, meta = FlinkSqlExtractor().extract(SCRIPT)
    return OntologyBuilder().merge(flink_entities=entities, flink_relationships=relationships, flink_metadata=meta)


def validate(sql, ontology=None, **kwargs):
    result = validate_flink_sql(sql, ontology, **kwargs)
    json.dumps(result)  # results must be JSON-serializable for agents
    return result


def has(messages, *fragments):
    return any(all(f in m for f in fragments) for m in messages)


# --- syntax -------------------------------------------------------------------------------

def test_valid_select_has_no_errors_or_warnings():
    result = validate("SELECT order_id FROM orders")
    assert result["valid"] is True
    assert result["errors"] == [] and result["warnings"] == []
    assert result["checked"] == {"syntax": True, "ontology": False, "cluster": False}


def test_syntax_error_is_reported_with_its_statement_and_position():
    result = validate("SELECT 1;\nSELECT FROM WHERE (((")
    assert result["valid"] is False
    assert has(result["errors"], "statement 2", "line")


def test_empty_input_is_invalid():
    for sql in ("", "  \n;\n"):
        assert validate(sql)["valid"] is False


def test_flink_ddl_with_watermark_row_types_and_confluent_clauses_is_accepted():
    sql = """CREATE TABLE t (
      id INT, payload ROW<a INT, b ARRAY<STRING>>, ts TIMESTAMP(3),
      `$rowtime` TIMESTAMP_LTZ(3) NOT NULL METADATA VIRTUAL,
      PRIMARY KEY (id) NOT ENFORCED, WATERMARK FOR ts AS ts - INTERVAL '1' SECOND
    ) DISTRIBUTED BY HASH(id) INTO 2 BUCKETS WITH ('changelog.mode' = 'upsert')"""
    assert validate(sql)["valid"] is True


def test_unsupported_syntax_is_not_an_error_but_is_called_out():
    result = validate("CREATE CATALOG c WITH ('type' = 'generic_in_memory')")
    assert result["valid"] is True
    assert has(result["warnings"], "statement 1", "not checked")


@pytest.mark.parametrize("statement", ["SET 'a' = 'b'", "SHOW TABLES", "DROP TABLE t"])
def test_ordinary_statements_the_parser_does_not_model_are_not_called_out(statement):
    assert validate(statement)["warnings"] == []


def test_known_parser_gaps_are_reported_as_errors_with_a_caveat():
    sql = "SELECT * FROM TABLE(f(input => TABLE t PARTITION BY k))"
    result = validate(sql)
    assert result["valid"] is False
    assert has(result["warnings"], "process table", "parser")


def test_match_recognize_with_a_within_bound_is_valid():
    sql = ("SELECT * FROM t MATCH_RECOGNIZE (PARTITION BY k ORDER BY ts MEASURES A.x AS ax "
           "PATTERN (A{3,} B) WITHIN INTERVAL '2' HOUR DEFINE A AS A.x > 1, B AS B.x < 1)")
    assert validate(sql)["valid"] is True


# --- against the ontology -----------------------------------------------------------------

def test_known_tables_columns_and_joins_pass_cleanly(ontology):
    sql = "SELECT o.order_id, c.email FROM orders o JOIN customers c ON o.customer_id = c.customer_id"
    result = validate(sql, ontology)
    assert result["valid"] is True and result["warnings"] == []
    assert result["checked"]["ontology"] is True


def test_unknown_table_is_a_warning(ontology):
    result = validate("SELECT * FROM shipments", ontology)
    assert result["valid"] is True
    assert has(result["warnings"], "shipments", "not in the ontology")


def test_tables_created_in_the_same_script_and_ctes_are_known(ontology):
    sql = ("CREATE TABLE fresh (a INT) WITH ('topic'='fresh');\n"
           "INSERT INTO fresh WITH recent AS (SELECT * FROM orders) SELECT order_id FROM recent;\n"
           "SELECT a FROM fresh")
    assert validate(sql, ontology)["warnings"] == []


def test_unknown_column_in_a_qualified_reference_is_a_warning(ontology):
    result = validate("SELECT o.order_id, o.discount FROM orders o", ontology)
    assert result["valid"] is True
    assert has(result["warnings"], "discount", "orders")
    assert not has(result["warnings"], "order_id")


def test_an_insert_target_is_an_existing_table_so_checks_on_it_still_apply(ontology):
    result = validate("INSERT INTO orders SELECT o.discount FROM orders o JOIN products p ON o.order_id = p.product_id",
                      ontology)
    assert has(result["warnings"], "discount", "orders")
    assert has(result["warnings"], "orders", "products", "not known")


def test_unqualified_columns_stars_and_struct_access_are_not_flagged(ontology):
    assert validate("SELECT *, whatever, o.* FROM orders o", ontology)["warnings"] == []
    assert validate("SELECT `after`.id FROM orders o", ontology)["warnings"] == []


def test_join_unknown_to_the_ontology_is_a_warning(ontology):
    result = validate("SELECT 1 FROM orders o JOIN products p ON o.order_id = p.product_id", ontology)
    assert has(result["warnings"], "orders", "products", "not known")


def test_join_with_other_keys_than_the_ontology_names_the_known_keys(ontology):
    result = validate("SELECT 1 FROM orders o JOIN customers c ON o.order_id = c.customer_id", ontology)
    assert has(result["warnings"], "customer_id", "ontology knows")


def test_known_join_written_in_the_other_direction_is_fine(ontology):
    sql = "SELECT 1 FROM customers c JOIN orders o ON c.customer_id = o.customer_id"
    assert validate(sql, ontology)["warnings"] == []


def test_temporal_join_on_well_formed_tables_is_valid(ontology):
    sql = ("SELECT 1 FROM orders o JOIN customers FOR SYSTEM_TIME AS OF o.ts AS c "
           "ON o.customer_id = c.customer_id")
    result = validate(sql, ontology)
    assert result["valid"] is True and result["errors"] == []


def test_temporal_join_without_event_time_or_key_is_an_error(ontology):
    sql = ("SELECT 1 FROM orders o JOIN products FOR SYSTEM_TIME AS OF o.ts AS p "
           "ON o.order_id = p.product_id")
    result = validate(sql, ontology)
    assert result["valid"] is False
    assert has(result["errors"], "temporal", "products", "event time")
    assert has(result["errors"], "temporal", "products", "primary key")


def test_temporal_join_is_checked_against_tables_defined_in_the_same_script():
    sql = ("CREATE TABLE a (k INT, ts TIMESTAMP(3), WATERMARK FOR ts AS ts - INTERVAL '1' SECOND);\n"
           "CREATE TABLE b (k INT);\n"
           "SELECT 1 FROM a JOIN b FOR SYSTEM_TIME AS OF a.ts AS b ON a.k = b.k")
    from streamhouse_ontology.ontology.models import Ontology
    result = validate(sql, Ontology([], [], {}))
    assert result["valid"] is False
    assert has(result["errors"], "temporal", "'b'", "event time")


def test_syntax_errors_are_still_reported_alongside_ontology_checks(ontology):
    result = validate("SELECT * FROM shipments;\nSELECT FROM WHERE (((", ontology)
    assert result["valid"] is False and result["warnings"]


# --- cluster validation hook --------------------------------------------------------------

def test_cluster_errors_make_the_result_invalid():
    result = validate("SELECT 1", explain=lambda sql: ["Table 'x' not found"])
    assert result["valid"] is False and result["errors"] == ["Table 'x' not found"]
    assert result["checked"]["cluster"] is True


def test_cluster_validation_that_passes_marks_the_result_checked():
    result = validate("SELECT 1", explain=lambda sql: [])
    assert result["valid"] is True and result["checked"]["cluster"] is True


def test_unavailable_cluster_degrades_to_the_offline_result_with_a_warning():
    def explain(sql):
        raise ConnectionError("endpoint unreachable")

    result = validate("SELECT 1", explain=explain)
    assert result["valid"] is True
    assert result["checked"]["cluster"] is False
    assert has(result["warnings"], "cluster", "endpoint unreachable")


def test_the_cluster_is_not_asked_about_sql_that_does_not_parse():
    calls = []
    result = validate("SELECT FROM WHERE (((", explain=lambda sql: calls.append(sql) or [])
    assert result["valid"] is False and calls == []


def test_syntax_error_messages_do_not_contain_token_reprs():
    (error,) = validate("SELECT FROM WHERE (((")["errors"]
    assert "token_type" not in error and "<Token" not in error and "WHERE" in error


# --- cluster names and curated layers --------------------------------------------------------------------------

@pytest.fixture(scope="module")
def layered():
    from tests.test_agent_tools_layers import layered_ontology
    return layered_ontology()


def test_the_cluster_name_of_a_raw_table_is_known(layered):
    result = validate("SELECT transaction_id FROM `cdc.public.transactions`", layered)
    assert not has(result["warnings"], "not in the ontology")


def test_the_ontology_name_of_a_renamed_table_is_not_a_table_on_the_cluster(layered):
    result = validate("SELECT transaction_id FROM transactions", layered)
    assert has(result["warnings"], "'transactions'", "cdc.public.transactions", "dim_transactions")
    assert not has(result["warnings"], "is not in the ontology")


def test_columns_of_a_raw_table_are_checked_through_its_cluster_name(layered):
    result = validate("SELECT t.bogus FROM `cdc.public.transactions` t", layered)
    assert has(result["warnings"], "column 'bogus' not found in table 'cdc.public.transactions'")


def test_using_a_raw_table_when_a_gold_one_exists_is_flagged(layered):
    result = validate("SELECT transaction_id FROM `cdc.public.transactions`", layered)
    assert has(result["warnings"], "'cdc.public.transactions'", "raw", "'dim_transactions' (gold)")


def test_using_a_staging_table_when_a_gold_one_exists_is_flagged(layered):
    result = validate("SELECT transaction_id FROM src_transactions", layered)
    assert has(result["warnings"], "'src_transactions'", "staging", "'dim_transactions' (gold)")


def test_using_the_gold_table_or_a_table_without_a_better_sibling_is_not_flagged(layered):
    for sql in ("SELECT transaction_id FROM dim_transactions", "SELECT transaction_id FROM src_cards"):
        result = validate(sql, layered)
        assert not has(result["warnings"], "prefer"), sql
    assert validate("SELECT transaction_id FROM dim_transactions", layered)["warnings"] == []


def test_a_join_key_known_under_cluster_names_is_recognised(layered):
    sql = ("SELECT 1 FROM `cdc.public.transactions` t JOIN dim_customers c ON t.customer_id = c.customer_id")
    assert not has(validate(sql, layered)["warnings"], "is not known in the ontology")
    wrong = "SELECT 1 FROM `cdc.public.transactions` t JOIN dim_customers c ON t.transaction_id = c.customer_id"
    assert has(validate(wrong, layered)["warnings"], "uses", "but the ontology knows")
