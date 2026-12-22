# Using streamhouse-ontology: a walkthrough

This guide takes you from nothing to an ontology an agent can query, using only files in this repository: a Flink SQL script that describes a small retail platform (`tests/golden_ontology.sql`). No Kafka cluster or Confluent account is needed. Two optional parts need something extra: a Schema Registry (credentials) and an LLM endpoint (the enrichment step).

The output shown below was produced by running these exact commands against this repository, with two edits: the database name is shown as `postgres`, and long outputs are trimmed.

## 0. What you need

- [uv](https://docs.astral.sh/uv/) and Python 3.11 or newer
- a PostgreSQL with the pgvector extension; the script below starts one with Apple's `container` CLI
- oMLX server with the bge-small-en-v1.5-8bit model for embedding in 384 dimensions.

## 1. Set up

```bash
uv sync --extra dev
./scripts/start_postgresql.sh          # PostgreSQL + pgvector on localhost:5433, idempotent
export DATABASE_URL=postgresql://ontology:ontology@localhost:5433/postgres
export EMBEDDING_URL=http://localhost:7999/v1 EMBEDDING_MODEL=bge-small-en-v1.5-8bit EMBEDDING_API_KEY=local-key
uv run pytest                          # optional: the suite, storage tests included
```

## 2. See what each source knows

`streamhouse-build --dry-run` runs the extractors for the sources you give it, merges them and prints what it found, without touching the database.

```bash
uv run streamhouse-build --flink-sql tests/golden_ontology.sql --dry-run
```

Example of output
```
flink: 48 entities, 54 relationships, 8 tables with metadata
merged: 48 entities, 54 relationships, 8 with Flink metadata
warnings: 0
dry run: nothing written
```

Add `--json` to print the ontology itself (entities, relationships, and `flink_metadata` with the topic, primary key, event time and changelog mode of each table), or `-o file.json` to write it to a file. The Flink SQL gives tables, columns and types, primary keys, event time (from `WATERMARK FOR`), changelog mode, and the joins found in the `INSERT ... SELECT` pipelines. A table with no event time cannot take part in temporal joins.

The other two sources work the same way:

```bash
uv run streamhouse-build --dbt-path $YOUR_PROJECT/pipelines--dry-run
```

```bash
export SCHEMA_REGISTRY_URL=https://psrc-xxxxx.region.provider.confluent.cloud
export SCHEMA_REGISTRY_API_KEY=... SCHEMA_REGISTRY_API_SECRET=...      # or put them in a .env file
uv run streamhouse-build --schema-subject orders-value --schema-subject customers-value --dry-run
```

(The Schema Registry command needs credentials, so it is not run here.) Give one source to see only what its extractor finds; give several to see how they merge.

## 3. Build the ontology

`streamhouse-build` extracts from every source you name, merges them, stores the result in PostgreSQL and embeds it for search.

```bash
uv run streamhouse-build --flink-sql tests/golden_ontology.sql
```

```
flink: 48 entities, 54 relationships, 8 tables with metadata
merged: 48 entities, 54 relationships, 8 with Flink metadata
warnings: 0
stored in postgres on localhost (updated)
embedded: 48 entities
```

Run it again and nothing is re-embedded, because no text changed:

```
flink: 48 entities, 54 relationships, 8 tables with metadata
merged: 48 entities, 54 relationships, 8 with Flink metadata
warnings: 0
stored in postgres on localhost (updated)
embedded: 0 entities
```

Combine sources in one build (`--dbt-path`, `--flink-sql` and `--schema-subject` can be given together). Tables with the same name become one entity, and a Schema Registry record is linked to its table through the Kafka topic. Useful options:

- `--dry-run` extracts and merges, prints the result and stores nothing; no database needed.
- `--no-embeddings` skips the model.
- `--replace` also deletes stored entities that are not part of this build. Without it a build only adds and updates, so a partial build never erases earlier work.

## 4. Ask the ontology questions

`AgentTools` is what an LLM agent calls. Each tool returns plain dicts and lists. This script is `tools_demo.py`; run it with `uv run python tools_demo.py`:

```python
import os
from streamhouse_ontology.agent.tools import AgentTools
from streamhouse_ontology.embedding.pipeline import EmbeddingPipeline
from streamhouse_ontology.storage import db
from streamhouse_ontology.storage.queries import StorageLayer

tools = AgentTools(StorageLayer(db.connect_url(os.environ["DATABASE_URL"])), EmbeddingPipeline())

print(tools.list_concepts())
orders = tools.describe_concept("orders")
print({k: orders[k] for k in ("primary_key", "event_time_column", "changelog_mode", "temporal_join_safe")})
print([c["name"] + " " + c["flink_type"] for c in orders["columns"]])
print(tools.find_join_path("orders", "regions")["from_clause"])
print(tools.find_join_path("orders", "rates")["from_clause"])
unsafe = tools.find_join_path("orders", "audit_log")
print(unsafe["found"], unsafe["reason"] if not unsafe["found"] else unsafe["problems"])
print(tools.get_table_ddl("rates")["ddl"])
print([(h["name"], h.get("table"), round(h["score"], 2)) for h in tools.search_semantic("how much a customer paid", limit=3)])
check = tools.validate_flink_sql("SELECT o.order_id, o.discount FROM orders o JOIN products p ON o.order_id = p.product_id")
print(check["valid"], check["warnings"])
```

```
['audit_log', 'customer_regions', 'customers', 'item_details', 'order_items', 'order_lines', 'orders', 'orders_enriched', 'orders_enriched_asof', 'orders_priced', 'page_views', 'products', 'rates', 'regions', 'viewers']
{'primary_key': ['order_id'], 'event_time_column': 'ts', 'changelog_mode': 'append', 'temporal_join_safe': True}
['order_id INT', 'customer_id INT', 'currency STRING', 'amount DECIMAL(10, 2)', 'status STRING', 'ts TIMESTAMP(3)']
FROM `orders`
  JOIN `customers` ON `orders`.`customer_id` = `customers`.`customer_id`
  JOIN `regions` ON `customers`.`region_id` = `regions`.`region_id`
FROM `orders`
  JOIN `rates` FOR SYSTEM_TIME AS OF `orders`.`ts` ON `orders`.`currency` = `rates`.`currency`
False no join path between 'orders' and 'audit_log' in the ontology
CREATE TABLE `rates` (
  `currency` STRING,
  `rate` DOUBLE,
  `ts` TIMESTAMP(3),
  PRIMARY KEY (`currency`) NOT ENFORCED,
  WATERMARK FOR `ts` AS ts - INTERVAL '1' SECOND
) COMMENT 'Exchange rates to USD'
WITH (
  'changelog.mode' = 'upsert'
);
[('customers', None, 0.52), ('orders', None, 0.43), ('orders_priced', None, 0.41)]
True ["statement 1: join between 'orders' and 'products' is not known in the ontology", "statement 1: column 'discount' not found in table 'orders'"]
```

What each call is for:

- `describe_concept` gives columns with Flink types, key, event time, watermark, changelog mode, topic, joins and lineage. `temporal_join_safe` is true only with both an event time and a primary key.
- `find_join_path` returns a ready `FROM` clause. The temporal join is written with `FOR SYSTEM_TIME AS OF` because both tables allow it; for a table without event time or key it would refuse and say why.
- `get_table_ddl` rebuilds the `CREATE TABLE` from the ontology.
- `validate_flink_sql` checks syntax, then names, columns and joins against the ontology. Here it warns that `orders` and `products` are never joined in the known pipelines and that `discount` is not a column of `orders`. A temporal join on a table without event time is an error, not a warning.

### How good is the semantic search?

It embeds each entity's name and description with a model served over an OpenAI-compatible API (`EMBEDDING_URL`, `EMBEDDING_MODEL`; a 384-dimension model such as `bge-small-en-v1.5`). The six spot-check queries below were run with the earlier local `all-MiniLM-L6-v2` model and have not been rerun with the served one:

| Query | Top hits |
|---|---|
| exchange rate | `rates` (0.85), then `currency` of `orders` and `rates` |
| order total | `amount` of `orders` (0.86) |
| customer email address | `email` of `customers` (0.89) |
| product price | `price` of `products` (0.83) |
| when did the order happen | `order_lines`, `order_items`: wrong (the timestamp column `ts` has no description) |
| how much a customer paid | `customers`, `orders`: wrong, the paraphrase is too far from the column names |

Search works when the query is close to a name or description, and it improves with descriptions: columns without one are found by name alone. That is what the enrichment step is for.

## 5. Enrich with an LLM

LLM agents propose what the sources cannot know: joins, business synonyms and descriptions, and metrics. You review each suggestion; nothing is stored without your approval. Point it at any OpenAI-compatible endpoint, in the environment or a `.env` file:

```bash
export LLM_URL=http://localhost:11434/v1          # for example Ollama
export LLM_MODEL=your-model
export LLM_API_KEY=...                            # only if the endpoint needs one
```

Draft only, to see what the model proposes (here with metrics, which small models do well: 22 suggestions at confidence 0.85 or more, in about a minute):

```bash
uv run streamhouse-enrich --only metrics --min-confidence 0.85 --dry-run
```

```
asking the model (this can take a while)...
metrics (22):
  [0.98] metric on customers: customer_count
         definition: COUNT(*)
         description: Total number of customers in the dimension table.
         why: The table is a dimension with a primary key customer_id, so COUNT(*) gives the number of distinct customers held.
  [0.98] metric on orders: total_order_value
         definition: SUM(amount)
         description: Total sum of all order amounts in the stream.
         why: Direct aggregation of the order total amount column, giving the grand value of all orders.
  [0.95] metric on orders: orders_by_currency
         definition: COUNT(*)
         description: Number of orders per currency.
         group by: currency
         why: Groups orders by currency to reveal which currencies dominate order volume.
  ...
```

Every suggestion is checked against the ontology before you see it: tables and columns must exist, a join must be new and must not close a cycle with the known joins, and a metric must be one aggregate expression over the table's own columns. What was dropped is listed under `warnings`. For example, asking for joins on this ontology, the model re-proposed three joins the ontology already knew and all three were dropped:

```
nothing to review
warnings: 3
  joins: dropped order_items -> orders: already known to the ontology
  joins: dropped regions -> customers: already known to the ontology
  joins: dropped rates -> orders: already known to the ontology
```

To review for real, leave out `--dry-run`. For each suggestion answer `y` (approve), `n` (reject), `e` (edit) or `s` (skip the rest). Editing checks your changes against the ontology. This is a real session; the terminal does not echo typed answers, which were `y`, then `e` with Enter for each field and `currency` as the group-by column, then Ctrl-D. Note how the edit is refused because `currency` is not a column of `regions`, and how ending the input keeps the approval already given:

```
asking the model (this can take a while)...
warnings: 0

[1/2] metric on page_views: total_page_views   (confidence 0.98)
    definition: COUNT(*)
    description: Total number of page views observed.
    why: A plain count of all rows gives the overall volume of traffic recorded in the stream.
Approve? [y]es / [n]o / [e]dit / [s]kip rest: 
[2/2] metric on regions: region_count   (confidence 0.98)
    definition: COUNT(DISTINCT region_id)
    description: Number of regions loaded in the reference table.
    why: Only region_id is the primary key, so the number of distinct regions equals the number of region rows.
Approve? [y]es / [n]o / [e]dit / [s]kip rest: name [region_count]: description [Number of regions loaded in the reference table.]: definition [COUNT(DISTINCT region_id)]: dimensions (comma separated) []:   unknown dimension 'currency' in table 'regions'
dimensions (comma separated) []:   unknown dimension 'n' in table 'regions'
dimensions (comma separated) []:   unknown dimension 's' in table 'regions'
dimensions (comma separated) []: 
review stopped; keeping what was approved so far
approved 1 of 2 (metrics 1)
```

Approved suggestions are stored in the `enrichment_metadata` table, marked human-approved; suggestions you approved are not shown again on later runs, and rejected ones come back. Approving only records the suggestion: it does not yet change the ontology's joins, descriptions or the agent tools.

Notes on small models:

- Reasoning models spend minutes thinking before they answer. If calls time out, set `LLM_DISABLE_THINKING=1` (servers such as oMLX and vLLM then skip the reasoning) and keep `LLM_MAX_TOKENS` modest; both are bounded by default (`LLM_TIMEOUT` 300 s, `LLM_MAX_TOKENS` 8192).
- They sometimes return malformed JSON. Stray entries are dropped, and a table whose answer cannot be used shows up under `warnings` without stopping the run. Results differ from run to run.

## 6. Check queries against the ontology

`streamhouse-validate` runs a file of golden queries (Flink SQL an agent should be able to write) through the validator and exits with status 1 if one fails, so it can gate CI. The repository ships 30 for this ontology:

```bash
uv run streamhouse-validate --golden-queries tests/golden_queries.json --strict
```

```
PASS select_columns  Pick two columns
PASS select_filter  Filter paid orders above 100
...
30/30 passed
```

`--strict` makes warnings fail too. `tests/golden_negative_queries.json` holds 11 queries that must be rejected (a temporal join on a table without event time or key, an unknown table or column, an unknown join, wrong join keys, bad syntax); in the test suite each must produce a specific message. Your own file has this shape (only `sql` is required):

```json
[
  {"id": "orders_with_customers", "description": "Join orders with customers",
   "sql": "SELECT o.order_id, c.email FROM orders o JOIN customers c ON o.customer_id = c.customer_id",
   "expected_columns": ["order_id", "email"], "entity_references": ["orders", "customers"]}
]
```

## 7. Use your own project

Point the same commands at your sources:

```bash
uv run streamhouse-build \
  --dbt-path path/to/dbt_project \
  --flink-sql path/to/flink_sql_directory \
  --schema-subject orders-value --registry-url https://...
```

- `--flink-sql` accepts scripts, directories, and the output of `SHOW CREATE TABLE` from a Flink catalog (the Confluent `DISTRIBUTED BY ... INTO n BUCKETS` clause is understood).
- Sources are extracted first, so a failing source (an unreachable registry, for example) stops the build before anything is written.
- The more descriptions your dbt models and Flink tables carry, the better the semantic search and the enrichment prompts get.

## 8. When something goes wrong

| Symptom | Cause and fix |
|---|---|
| `uv run` prints nothing and exits 137 | the Python interpreter is being killed (seen with a uv-managed CPython 3.12.13 on macOS); rebuild the environment: `uv sync --extra dev --python 3.11` |
| `error: no database URL` | pass `--db-url` or set `DATABASE_URL` |
| `error: cannot connect to the database` | start it with `./scripts/start_postgresql.sh`; the URL is never echoed because it may hold a password |
| `the ontology database is empty; run streamhouse-build first` | `enrich` and `validate` read what `build` stored |
| `syntax error` on SQL that is valid Flink | the offline parser does not cover `MATCH_RECOGNIZE`, process table functions or `CREATE TABLE ... LIKE`; confirm on a cluster |
| `LLM call failed: Request timed out` | see the notes on small models above |
| enrich shows `nothing to review` | everything proposed was already known, already approved, or below `--min-confidence`; check `warnings` |

## 9. Clean up

```bash
container stop streamhouse-ontology-pg && container rm streamhouse-ontology-pg   # remove the database container
```

To start the ontology over inside the same database, build with `--replace`.
