import pytest
import sqlglot
from sqlglot import exp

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
    assert meta.args["virtual"] is False


def test_metadata_column_constraint_variants():
    sql = """CREATE TABLE events (
        ts1 TIMESTAMP_LTZ(3) METADATA FROM 'timestamp' VIRTUAL,
        ts2 TIMESTAMP_LTZ(3) METADATA VIRTUAL,
        ts3 TIMESTAMP_LTZ(3) METADATA FROM 'timestamp',
        ts4 INT METADATA
    ) WITH ('topic' = 'events')"""
    constraints = list(sqlglot.parse_one(sql, read="flink").find_all(MetadataColumnConstraint))
    assert len(constraints) == 4
    assert constraints[0].args["from_key"].name == "timestamp"
    assert constraints[0].args["virtual"] is True
    assert constraints[1].args["from_key"] is None
    assert constraints[1].args["virtual"] is True
    assert constraints[2].args["from_key"].name == "timestamp"
    assert constraints[2].args["virtual"] is False
    assert constraints[3].args["from_key"] is None
    assert constraints[3].args["virtual"] is False


def test_window_tvf_parses():
    sql = "SELECT window_start FROM TABLE(TUMBLE(TABLE clicks, DESCRIPTOR(ts), INTERVAL '1' MINUTE))"
    assert sqlglot.parse_one(sql, read="flink") is not None


@pytest.mark.parametrize(
    "sql",
    [
        "SELECT window_start, window_end, COUNT(*) FROM TABLE(TUMBLE(TABLE bids, DESCRIPTOR(bidtime), INTERVAL '10' MINUTE)) GROUP BY window_start, window_end",
        "SELECT window_start, window_end, COUNT(*) FROM TABLE(HOP(TABLE bids, DESCRIPTOR(bidtime), INTERVAL '5' MINUTE, INTERVAL '10' MINUTE)) GROUP BY window_start, window_end",
        "SELECT window_start, window_end, COUNT(*) FROM TABLE(CUMULATE(TABLE bids, DESCRIPTOR(bidtime), INTERVAL '1' HOUR, INTERVAL '1' DAY)) GROUP BY window_start, window_end",
        "SELECT window_start, window_end, COUNT(*) FROM TABLE(SESSION(TABLE bids, DESCRIPTOR(bidtime), INTERVAL '10' MINUTE)) GROUP BY window_start, window_end",
        "SELECT window_start, window_end, user_id, COUNT(*) FROM TABLE(SESSION(TABLE bids, DESCRIPTOR(bidtime), DESCRIPTOR(user_id), INTERVAL '10' MINUTE)) GROUP BY window_start, window_end, user_id",
    ],
)
def test_all_window_tvf_types_parse(sql):
    parsed = sqlglot.parse_one(sql, read="flink")
    assert parsed is not None
    assert isinstance(parsed, exp.Select)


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


@pytest.mark.parametrize(
    "sql",
    [
        "SELECT * FROM (SELECT *, ROW_NUMBER() OVER (PARTITION BY user_id ORDER BY proc_time ASC) AS row_num FROM user_logins) WHERE row_num = 1",
        "SELECT * FROM (SELECT *, ROW_NUMBER() OVER (PARTITION BY order_id ORDER BY order_time DESC) AS row_num FROM orders) WHERE row_num = 1",
        "SELECT * FROM (SELECT category, item_id, sales, ROW_NUMBER() OVER (PARTITION BY category ORDER BY sales DESC) AS rank_num FROM category_sales) WHERE rank_num <= 3",
        "SELECT * FROM (SELECT window_start, window_end, category, total_sales, ROW_NUMBER() OVER (PARTITION BY window_start, window_end ORDER BY total_sales DESC) AS rk FROM (SELECT window_start, window_end, category, SUM(sales) AS total_sales FROM TABLE(TUMBLE(TABLE sales, DESCRIPTOR(sale_time), INTERVAL '1' HOUR)) GROUP BY window_start, window_end, category)) WHERE rk <= 3",
    ],
)
def test_deduplication_and_top_n_queries(sql):
    parsed = sqlglot.parse_one(sql, read="flink")
    assert parsed is not None
    assert isinstance(parsed, exp.Select)


@pytest.mark.parametrize(
    "sql",
    [
        # Regular Joins
        "SELECT * FROM orders o INNER JOIN customers c ON o.customer_id = c.id",
        "SELECT * FROM orders o LEFT JOIN customers c ON o.customer_id = c.id",
        "SELECT * FROM orders o RIGHT JOIN customers c ON o.customer_id = c.id",
        "SELECT * FROM orders o FULL OUTER JOIN customers c ON o.customer_id = c.id",
        "SELECT * FROM orders o CROSS JOIN customers c",
        # Interval Joins
        "SELECT * FROM orders o JOIN shipments s ON o.order_id = s.order_id WHERE s.ship_time BETWEEN o.order_time AND o.order_time + INTERVAL '4' HOUR",
        "SELECT * FROM orders o JOIN shipments s ON o.order_id = s.order_id AND o.order_time >= s.ship_time - INTERVAL '10' MINUTE AND o.order_time <= s.ship_time + INTERVAL '1' HOUR",
        # Temporal Joins
        "SELECT * FROM orders AS o JOIN rates FOR SYSTEM_TIME AS OF o.order_time AS r ON o.currency = r.currency",
        "SELECT * FROM orders AS o JOIN customers FOR SYSTEM_TIME AS OF o.proc_time AS c ON o.customer_id = c.id",
        # Window Join
        "SELECT o.order_id, o.amount, s.ship_time FROM TABLE(TUMBLE(TABLE orders, DESCRIPTOR(order_time), INTERVAL '1' HOUR)) o JOIN TABLE(TUMBLE(TABLE shipments, DESCRIPTOR(ship_time), INTERVAL '1' HOUR)) s ON o.window_start = s.window_start AND o.window_end = s.window_end AND o.order_id = s.order_id",
        # UNNEST Joins
        "SELECT o.order_id, tag FROM orders o CROSS JOIN UNNEST(o.tags) AS t (tag)",
        "SELECT o.order_id, tag FROM orders o, UNNEST(o.tags) AS t (tag)",
        "SELECT o.order_id, tag FROM orders o LEFT JOIN UNNEST(o.tags) AS t (tag) ON TRUE",
        "SELECT o.order_id, tag, pos FROM orders o LEFT JOIN UNNEST(o.tags) WITH ORDINALITY AS t (tag, pos) ON TRUE",
    ],
)
def test_flink_joins_parse(sql):
    parsed = sqlglot.parse_one(sql, read="flink")
    assert parsed is not None


@pytest.mark.parametrize(
    "sql",
    [
        "SELECT * FROM ticker MATCH_RECOGNIZE (PARTITION BY symbol ORDER BY rowtime MEASURES ST_FIRST(A.rowtime) AS start_t, LAST(B.rowtime) AS end_t ONE ROW PER MATCH AFTER MATCH SKIP PAST LAST ROW PATTERN (A+ B+) DEFINE A AS A.price > 100, B AS B.price < 100)",
        "SELECT * FROM ticker MATCH_RECOGNIZE (PARTITION BY symbol ORDER BY rowtime MEASURES A.price AS a_price ALL ROWS PER MATCH AFTER MATCH SKIP TO NEXT ROW PATTERN (A B) DEFINE A AS A.price > 50, B AS B.price > A.price)",
        "SELECT * FROM events MATCH_RECOGNIZE (PARTITION BY user_id ORDER BY event_time MEASURES FIRST(A.event_time) AS start_ts, LAST(C.event_time) AS end_ts ONE ROW PER MATCH AFTER MATCH SKIP PAST LAST ROW PATTERN (A B* C?) DEFINE A AS A.action = 'LOGIN', B AS B.action = 'VIEW', C AS C.action = 'PURCHASE')",
    ],
)
def test_match_recognize_cep_queries_parse(sql):
    parsed = sqlglot.parse_one(sql, read="flink")
    assert parsed is not None
    assert parsed.find(exp.MatchRecognize) is not None


@pytest.mark.parametrize(
    "sql",
    [
        "SELECT supplier_id, rating, COUNT(*) FROM products GROUP BY GROUPING SETS ((supplier_id, rating), (supplier_id), ())",
        "SELECT supplier_id, rating, COUNT(*) FROM products GROUP BY ROLLUP (supplier_id, rating)",
        "SELECT supplier_id, rating, COUNT(*) FROM products GROUP BY CUBE (supplier_id, rating)",
        "SELECT dept_id, COUNT(*) AS total_emps, COUNT(*) FILTER (WHERE salary > 50000) AS high_earners FROM employees GROUP BY dept_id",
        "SELECT user_id, COUNT(*) OVER w, SUM(amount) OVER w FROM orders WINDOW w AS (PARTITION BY user_id ORDER BY order_time RANGE BETWEEN INTERVAL '1' HOUR PRECEDING AND CURRENT ROW)",
        "SELECT user_id, order_time, AVG(amount) OVER (PARTITION BY user_id ORDER BY order_time ROWS BETWEEN 5 PRECEDING AND CURRENT ROW) FROM orders",
        "SELECT user_id, order_time, SUM(amount) OVER (PARTITION BY user_id ORDER BY order_time ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) FROM orders",
    ],
)
def test_group_aggregations_and_over_windows_parse(sql):
    parsed = sqlglot.parse_one(sql, read="flink")
    assert parsed is not None


@pytest.mark.parametrize(
    "sql",
    [
        "SELECT id, name FROM employees_us UNION ALL SELECT id, name FROM employees_eu",
        "SELECT id, name FROM employees_us UNION SELECT id, name FROM employees_eu",
        "SELECT id FROM employees_us INTERSECT SELECT id FROM employees_eu",
        "SELECT id FROM employees_us EXCEPT SELECT id FROM employees_eu",
        "WITH summary AS (SELECT department, AVG(salary) AS avg_sal FROM employees GROUP BY department) SELECT * FROM summary WHERE avg_sal > 80000",
        "WITH high_spenders AS (SELECT user_id, SUM(amount) AS total FROM orders GROUP BY user_id HAVING SUM(amount) > 10000), fraud_flagged AS (SELECT user_id FROM fraud_events WHERE severity = 'HIGH') SELECT h.user_id, h.total FROM high_spenders h JOIN fraud_flagged f ON h.user_id = f.user_id",
    ],
)
def test_set_operations_and_ctes_parse(sql):
    parsed = sqlglot.parse_one(sql, read="flink")
    assert parsed is not None


@pytest.mark.parametrize(
    "sql",
    [
        "SELECT * FROM orders /*+ OPTIONS('source.startup.mode'='earliest-offset') */",
        "INSERT INTO sink_orders /*+ OPTIONS('sink.parallelism'='4') */ SELECT * FROM orders",
    ],
)
def test_dynamic_table_hints_parse(sql):
    parsed = sqlglot.parse_one(sql, read="flink")
    assert parsed is not None


@pytest.mark.parametrize(
    "sql",
    [
        # Comprehensive CREATE TABLE with all Flink column types, constraints, computed columns, metadata and options
        """CREATE TABLE orders (
            order_id BIGINT,
            user_id BIGINT,
            order_time TIMESTAMP(3),
            amount DECIMAL(10, 2),
            tags ARRAY<STRING>,
            details ROW<delivery_type STRING, zip_code INT>,
            raw_bytes BYTES,
            metadata_ts TIMESTAMP_LTZ(3) METADATA FROM 'timestamp' VIRTUAL,
            metadata_headers MAP<STRING, BYTES> METADATA FROM 'headers',
            proc_time AS PROCTIME(),
            total_with_tax AS amount * 1.08,
            PRIMARY KEY (order_id) NOT ENFORCED,
            WATERMARK FOR order_time AS order_time - INTERVAL '5' SECOND
        ) PARTITIONED BY (user_id) WITH (
            'connector' = 'kafka',
            'topic' = 'orders',
            'properties.bootstrap.servers' = 'localhost:9092',
            'format' = 'json'
        )""",
        "CREATE TABLE sensor_readings (device_id INT, reading_time TIMESTAMP(3), celsius DOUBLE, fahrenheit AS celsius * 9 / 5 + 32, WATERMARK FOR reading_time AS reading_time) WITH ('topic' = 'readings')",
        "CREATE TEMPORARY TABLE temp_orders (id INT, amt DECIMAL) WITH ('connector' = 'datagen')",
        "CREATE VIEW v_active_users AS SELECT user_id, COUNT(*) AS cnt FROM user_actions GROUP BY user_id",
        "CREATE TEMPORARY VIEW temp_v AS SELECT * FROM temp_orders WHERE amt > 10",
        "DROP TABLE IF EXISTS orders",
        "DROP VIEW IF EXISTS v_active_users",
        "ALTER TABLE orders SET ('scan.startup.mode' = 'latest-offset')",
        "INSERT INTO processed_orders SELECT order_id, user_id, amount FROM orders WHERE amount > 0",
        "INSERT OVERWRITE processed_orders SELECT order_id, user_id, amount FROM orders",
        "INSERT INTO customers (id, name, email) VALUES (1, 'Alice', 'alice@example.com'), (2, 'Bob', 'bob@example.com')",
    ],
)
def test_flink_ddl_and_dml_parse(sql):
    parsed = sqlglot.parse_one(sql, read="flink")
    assert parsed is not None


@pytest.mark.parametrize(
    "sql",
    [
        # JSON functions
        "SELECT JSON_VALUE(payload, '$.customer.id'), JSON_QUERY(payload, '$.items'), JSON_EXISTS(payload, '$.error'), JSON_OBJECT('key' VALUE id, 'val' VALUE amount), JSON_ARRAY(1, 2, 3) FROM event_stream",
        # String functions
        "SELECT UPPER(name), LOWER(category), CONCAT(first_name, ' ', last_name), SUBSTRING(code, 1, 3), TRIM(BOTH ' ' FROM name), REGEXP_EXTRACT(email, '([^@]+)@(.+)', 1), SPLIT_INDEX(tags, ',', 0) FROM users",
        # Datetime functions
        "SELECT CURRENT_TIMESTAMP, CURRENT_WATERMARK(order_time), TO_TIMESTAMP_LTZ(1600000000000, 3), DATE_FORMAT(order_time, 'yyyy-MM-dd HH:mm:ss'), TIMESTAMPADD(MINUTE, 30, order_time), TIMESTAMPDIFF(MINUTE, start_time, end_time) FROM logs",
        # Collections
        "SELECT ARRAY[1, 2, 3], MAP['a', 10, 'b', 20], ROW(1, 'test', TRUE) FROM src",
        "SELECT arr[1], map_col['key'], row_col.sub_field FROM complex_table",
        # Conditionals & subqueries
        "SELECT CASE WHEN score >= 90 THEN 'A' WHEN score >= 80 THEN 'B' ELSE 'C' END AS grade, COALESCE(phone, mobile, 'N/A'), NULLIF(status, '') FROM students",
        "SELECT * FROM orders WHERE customer_id IN (SELECT id FROM vip_customers) AND EXISTS (SELECT 1 FROM line_items li WHERE li.order_id = orders.id)",
    ],
)
def test_builtin_functions_and_expressions_parse(sql):
    parsed = sqlglot.parse_one(sql, read="flink")
    assert parsed is not None
