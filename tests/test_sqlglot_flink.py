import sqlglot

from streamhouse_ontology.sqlglot_flink import Flink, MetadataColumnConstraint, Watermark

DDL = """CREATE TABLE orders (
  order_id INT,
  order_time TIMESTAMP(3),
  ts TIMESTAMP_LTZ(3) METADATA FROM 'timestamp',
  PRIMARY KEY (order_id) NOT ENFORCED,
  WATERMARK FOR order_time AS order_time - INTERVAL '5' SECOND
) WITH ('topic' = 'orders')"""


def test_flink_dialect_is_registered_by_name():
    assert sqlglot.parse_one("SELECT 1", read="flink") is not None
    assert Flink is not None


def test_watermark_clause_yields_watermark_node_with_column():
    (wm,) = sqlglot.parse_one(DDL, read="flink").find_all(Watermark)
    assert wm.args["column"].name == "order_time"


def test_metadata_column_constraint_keeps_the_key():
    (meta,) = sqlglot.parse_one(DDL, read="flink").find_all(MetadataColumnConstraint)
    assert meta.args["from_key"].name == "timestamp"


def test_window_tvf_parses():
    sql = "SELECT window_start FROM TABLE(TUMBLE(TABLE clicks, DESCRIPTOR(ts), INTERVAL '1' MINUTE))"
    assert sqlglot.parse_one(sql, read="flink") is not None


def test_row_column_types_parse_alongside_a_watermark():
    sql = ("CREATE TABLE t (id INT, `after` ROW<id BIGINT, name STRING>, ts TIMESTAMP(3), "
           "WATERMARK FOR ts AS ts - INTERVAL '1' SECOND) WITH ('topic' = 't')")
    (wm,) = sqlglot.parse_one(sql, read="flink").find_all(Watermark)
    assert wm.args["column"].name == "ts"


def test_nested_row_types_and_cast_to_row_parse():
    sqlglot.parse_one("CREATE TABLE t (x ARRAY<ROW<a INT, b STRING>>, m MAP<STRING, ROW<a INT>>)", read="flink")
    sqlglot.parse_one("SELECT CAST(ROW(1, 'a') AS ROW<a INT, b STRING>) FROM t", read="flink")


def test_row_constructor_and_row_number_still_parse():
    sqlglot.parse_one("SELECT ROW(1, 2) AS r, row_number() OVER (PARTITION BY a ORDER BY b) FROM t", read="flink")
