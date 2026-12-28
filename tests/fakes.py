"""Test doubles shared by several test modules."""
import hashlib

from streamhouse_ontology.extractors.flink_sql_extractor import FlinkSqlExtractor
from streamhouse_ontology.ontology.builder import OntologyBuilder

EMBEDDING_DIM = 384


class FakeEncoder:
    """Deterministic stand-in for the served embedding model; records every batch it is given."""

    def __init__(self, dim=EMBEDDING_DIM):
        self.dim, self.calls = dim, []

    def __call__(self, texts):
        self.calls.append(list(texts))
        return [self.vector(t) for t in texts]

    def vector(self, text):
        digest = hashlib.sha256(text.encode()).digest()
        raw = [(digest[i % len(digest)] - 127.5) for i in range(self.dim)]
        norm = sum(x * x for x in raw) ** 0.5
        return [x / norm for x in raw]


ONTOLOGY_SCRIPT = """
CREATE TABLE regions (
  region_id INT, name STRING COMMENT 'Region name',
  PRIMARY KEY (region_id) NOT ENFORCED
) COMMENT 'Sales regions' WITH ('topic' = 'regions', 'changelog.mode' = 'upsert');
CREATE TABLE customers (
  customer_id INT, email STRING COMMENT 'Customer email', region_id INT, ts TIMESTAMP(3),
  PRIMARY KEY (customer_id) NOT ENFORCED,
  WATERMARK FOR ts AS ts - INTERVAL '5' SECOND
) COMMENT 'Customer dimension' WITH ('topic' = 'customers', 'changelog.mode' = 'upsert');
CREATE TABLE orders (
  order_id INT, customer_id INT, currency STRING, amount DECIMAL(10, 2) COMMENT 'Order total', ts TIMESTAMP(3),
  PRIMARY KEY (order_id) NOT ENFORCED,
  WATERMARK FOR ts AS ts - INTERVAL '5' SECOND
) COMMENT 'Customer orders' WITH ('topic' = 'orders_topic');
CREATE TABLE rates (
  currency STRING, rate DOUBLE, ts TIMESTAMP(3),
  PRIMARY KEY (currency) NOT ENFORCED,
  WATERMARK FOR ts AS ts - INTERVAL '1' SECOND
) WITH ('topic' = 'rates', 'changelog.mode' = 'upsert');
CREATE TABLE products (product_id INT, name STRING) WITH ('topic' = 'products');
CREATE TABLE islands (x INT) WITH ('topic' = 'islands');
INSERT INTO enriched SELECT o.order_id FROM orders o JOIN customers c ON o.customer_id = c.customer_id;
INSERT INTO enriched_temporal SELECT o.order_id FROM orders o
  JOIN customers FOR SYSTEM_TIME AS OF o.ts AS c ON o.customer_id = c.customer_id;
INSERT INTO regional SELECT c.customer_id FROM customers c JOIN regions r ON c.region_id = r.region_id;
INSERT INTO priced SELECT o.order_id FROM orders o JOIN rates FOR SYSTEM_TIME AS OF o.ts AS r ON o.currency = r.currency;
INSERT INTO bad_temporal SELECT o.order_id FROM orders o
  JOIN products FOR SYSTEM_TIME AS OF o.ts AS p ON o.order_id = p.product_id;
"""


def build_ontology():
    """The ontology the agent-tool, golden-query and CLI tests run against, built from ONTOLOGY_SCRIPT."""
    entities, relationships, meta = FlinkSqlExtractor().extract(ONTOLOGY_SCRIPT)
    return OntologyBuilder().merge(flink_entities=entities, flink_relationships=relationships, flink_metadata=meta)


class FakeLLM:
    """Stand-in for the enrichment LLM: answers by schema type from scripted responses and records prompts.

    `responses` maps a response schema (class) to a list consumed one per ask; each item is a dict (validated
    through the schema), a schema instance, or an exception to raise. An exhausted or unscripted schema
    answers with an empty instance, like a model with nothing to suggest.
    """

    def __init__(self, responses=None):
        self.responses = {schema: list(items) for schema, items in (responses or {}).items()}
        self.prompts = []

    def ask(self, prompt, schema):
        self.prompts.append(prompt)
        queue = self.responses.get(schema, [])
        item = queue.pop(0) if queue else schema()
        if isinstance(item, BaseException):
            raise item
        return schema.model_validate(item) if isinstance(item, dict) else item
