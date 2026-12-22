import pytest

from streamhouse_ontology.extractors.sql_lineage import JoinInfo, SqlParseError, analyze_sql, split_statements, strip_confluent_clauses


def test_collects_tables_from_from_clause():
    assert analyze_sql("SELECT * FROM orders").tables == ["orders"]


def test_collects_joined_tables_in_order_without_duplicates():
    sql = "SELECT 1 FROM orders o JOIN customers c ON o.customer_id = c.customer_id JOIN orders o2 ON o2.id = o.id"
    assert analyze_sql(sql).tables == ["orders", "customers"]


def test_equi_join_yields_join_info_from_left_to_joined_table():
    sql = "SELECT o.order_id, c.email FROM orders o JOIN customers c ON o.customer_id = c.customer_id"
    assert analyze_sql(sql).joins == [JoinInfo("orders", "customers", (("customer_id", "customer_id"),), "inner", False)]


def test_join_key_pairs_are_oriented_regardless_of_on_clause_order():
    sql = "SELECT 1 FROM orders o JOIN customers c ON c.id = o.customer_id"
    assert analyze_sql(sql).joins[0].key_pairs == (("customer_id", "id"),)


def test_multiple_conditions_collect_all_key_pairs():
    sql = "SELECT 1 FROM a JOIN b ON a.x = b.x AND a.y = b.z"
    assert analyze_sql(sql).joins[0].key_pairs == (("x", "x"), ("y", "z"))


@pytest.mark.parametrize(
    "keyword,kind", [("JOIN", "inner"), ("INNER JOIN", "inner"), ("LEFT JOIN", "left"),
                     ("RIGHT JOIN", "right"), ("FULL OUTER JOIN", "full")]
)
def test_join_kind(keyword, kind):
    assert analyze_sql(f"SELECT 1 FROM a {keyword} b ON a.k = b.k").joins[0].kind == kind


def test_three_way_join_links_each_joined_table_to_its_left_side():
    sql = "SELECT 1 FROM a JOIN b ON a.k = b.k JOIN c ON b.j = c.j"
    assert [(j.left_table, j.right_table) for j in analyze_sql(sql).joins] == [("a", "b"), ("b", "c")]


def test_cte_names_are_not_tables_but_their_sources_are():
    sql = "WITH latest AS (SELECT * FROM orders) SELECT * FROM latest"
    assert analyze_sql(sql).tables == ["orders"]


def test_join_involving_a_cte_or_subquery_is_not_reported():
    sql = "WITH l AS (SELECT * FROM orders) SELECT 1 FROM l JOIN customers c ON l.customer_id = c.customer_id"
    assert analyze_sql(sql).joins == []
    sub = "SELECT 1 FROM customers c JOIN (SELECT * FROM orders) o ON o.customer_id = c.customer_id"
    assert analyze_sql(sub).joins == []
    assert sorted(analyze_sql(sub).tables) == ["customers", "orders"]


def test_cross_join_and_non_equi_join_are_not_reported():
    assert analyze_sql("SELECT 1 FROM a CROSS JOIN b").joins == []
    assert analyze_sql("SELECT 1 FROM a JOIN b ON a.t > b.t").joins == []


def test_qualified_names_reduce_to_the_table_name():
    assert analyze_sql("SELECT * FROM db.sch.orders").tables == ["orders"]


def test_backtick_quoting_parses():
    assert analyze_sql("SELECT `after`.id FROM `orders`").tables == ["orders"]


def test_invalid_sql_raises_sql_parse_error():
    with pytest.raises(SqlParseError):
        analyze_sql("SELECT FROM WHERE (((")


def test_window_tvf_reports_the_underlying_table_and_no_empty_name():
    sql = "SELECT window_start FROM TABLE(TUMBLE(TABLE clicks, DESCRIPTOR(ts), INTERVAL '1' MINUTE))"
    assert analyze_sql(sql).tables == ["clicks"]


def test_temporal_join_is_flagged():
    sql = "SELECT 1 FROM orders o JOIN customers FOR SYSTEM_TIME AS OF o.order_time AS c ON o.customer_id = c.customer_id"
    (join,) = analyze_sql(sql).joins
    assert join.temporal is True
    assert analyze_sql("SELECT 1 FROM a JOIN b ON a.k = b.k").joins[0].temporal is False


def test_default_dialect_understands_flink_ddl_clauses():
    # parses (no SqlParseError) only with the flink dialect
    analyze_sql("SELECT * FROM TABLE(TUMBLE(TABLE t, DESCRIPTOR(ts), INTERVAL '1' MINUTE))")


def test_split_statements_respects_strings_comments_and_empties():
    sql = "select 'a;b' from t; -- trailing; comment\n/* x; */ select 2 ;;\n"
    assert split_statements(sql) == ["select 'a;b' from t", "-- trailing; comment\n/* x; */ select 2"]


def test_split_statements_of_blank_text_is_empty():
    assert split_statements("  \n ") == []


@pytest.mark.parametrize(
    "text,expected",
    [
        ("CREATE TABLE t (a INT) DISTRIBUTED BY HASH(a) INTO 6 BUCKETS WITH ('x'='y')", "CREATE TABLE t (a INT)  WITH ('x'='y')"),
        ("create table t (a int) distributed by(a) into 1 buckets", "create table t (a int) "),
        ("CREATE TABLE t (a INT) DISTRIBUTED INTO 3 BUCKETS", "CREATE TABLE t (a INT) "),
        ("CREATE TABLE t (a INT) DISTRIBUTED BY (a, b) INTO 1 BUCKET", "CREATE TABLE t (a INT) "),
        ("SELECT 1", "SELECT 1"),
    ],
)
def test_strip_confluent_clauses_removes_only_the_distributed_clause(text, expected):
    assert strip_confluent_clauses(text) == expected


def test_sql_parse_error_messages_are_a_single_line_without_the_source_excerpt():
    with pytest.raises(SqlParseError) as exc:
        analyze_sql("SELECT\n  a,\n  b\nFROM\nWHERE (((\n")
    assert "\n" not in str(exc.value) and "\x1b" not in str(exc.value)


MATCH_RECOGNIZE_SQL = """SELECT * FROM {source}
MATCH_RECOGNIZE (
    PARTITION BY account_id
    ORDER BY `$rowtime`
    MEASURES A.account_id AS account_id, COUNT(A.amount) AS n
    ONE ROW PER MATCH
    AFTER MATCH SKIP PAST LAST ROW
    PATTERN (A B+) WITHIN INTERVAL '10' MINUTE
    DEFINE A AS A.amount > 100, B AS B.amount < 10
)"""


@pytest.mark.parametrize("source", ["transactions", "(SELECT * FROM transactions)"])
def test_match_recognize_is_parsed_and_its_source_table_is_found(source):
    """CEP models (fct_fraud_probe, fct_smb_spike) read a table through MATCH_RECOGNIZE."""
    assert analyze_sql(MATCH_RECOGNIZE_SQL.format(source=source)).tables == ["transactions"]
