-- The retail-style platform the golden queries are written against.
-- Tables cover the cases the validator distinguishes: event time and primary key (safe for temporal joins),
-- upsert dimensions, an append table without a key, and tables without event time (unsafe for temporal joins).
-- The INSERT statements are the pipelines that tell the ontology which joins exist.

CREATE TABLE customers (
  customer_id INT, email STRING COMMENT 'Customer email', name STRING, region_id INT, ts TIMESTAMP(3),
  PRIMARY KEY (customer_id) NOT ENFORCED,
  WATERMARK FOR ts AS ts - INTERVAL '5' SECOND
) COMMENT 'Customer dimension' WITH ('topic' = 'customers', 'changelog.mode' = 'upsert');

CREATE TABLE regions (
  region_id INT, region_name STRING,
  PRIMARY KEY (region_id) NOT ENFORCED
) COMMENT 'Sales regions, no event time' WITH ('topic' = 'regions', 'changelog.mode' = 'upsert');

CREATE TABLE products (
  product_id INT, product_name STRING, category STRING, price DECIMAL(10, 2), ts TIMESTAMP(3),
  PRIMARY KEY (product_id) NOT ENFORCED,
  WATERMARK FOR ts AS ts - INTERVAL '5' SECOND
) COMMENT 'Product catalogue' WITH ('topic' = 'products', 'changelog.mode' = 'upsert');

CREATE TABLE orders (
  order_id INT, customer_id INT, currency STRING, amount DECIMAL(10, 2) COMMENT 'Order total', status STRING,
  ts TIMESTAMP(3),
  PRIMARY KEY (order_id) NOT ENFORCED,
  WATERMARK FOR ts AS ts - INTERVAL '5' SECOND
) COMMENT 'Customer orders' WITH ('topic' = 'orders');

CREATE TABLE order_items (
  item_id INT, order_id INT, product_id INT, quantity INT, ts TIMESTAMP(3),
  PRIMARY KEY (item_id) NOT ENFORCED,
  WATERMARK FOR ts AS ts - INTERVAL '5' SECOND
) COMMENT 'Lines of an order' WITH ('topic' = 'order_items');

CREATE TABLE rates (
  currency STRING, rate DOUBLE, ts TIMESTAMP(3),
  PRIMARY KEY (currency) NOT ENFORCED,
  WATERMARK FOR ts AS ts - INTERVAL '1' SECOND
) COMMENT 'Exchange rates to USD' WITH ('topic' = 'rates', 'changelog.mode' = 'upsert');

CREATE TABLE page_views (
  view_id BIGINT, customer_id INT, url STRING, ts TIMESTAMP(3),
  WATERMARK FOR ts AS ts - INTERVAL '10' SECOND
) COMMENT 'Web page views, append only, no key' WITH ('topic' = 'page_views');

CREATE TABLE audit_log (log_id INT, message STRING, level STRING)
  COMMENT 'No event time and no key' WITH ('topic' = 'audit_log');

INSERT INTO orders_enriched SELECT o.order_id, c.email
  FROM orders o JOIN customers c ON o.customer_id = c.customer_id;
INSERT INTO orders_enriched_asof SELECT o.order_id, c.email
  FROM orders o JOIN customers FOR SYSTEM_TIME AS OF o.ts AS c ON o.customer_id = c.customer_id;
INSERT INTO customer_regions SELECT c.customer_id, r.region_name
  FROM customers c JOIN regions r ON c.region_id = r.region_id;
INSERT INTO item_details SELECT i.item_id, p.product_name
  FROM order_items i JOIN products p ON i.product_id = p.product_id;
INSERT INTO order_lines SELECT o.order_id, i.item_id
  FROM order_items i JOIN orders o ON i.order_id = o.order_id;
INSERT INTO orders_priced SELECT o.order_id, r.rate
  FROM orders o JOIN rates FOR SYSTEM_TIME AS OF o.ts AS r ON o.currency = r.currency;
INSERT INTO viewers SELECT v.view_id, c.email
  FROM page_views v JOIN customers c ON v.customer_id = c.customer_id;
