# Using streamhouse-ontology

This guide shows hwo to createan ontology from an existing Confluent dbt project so an agent can build query.

## What you need

- [uv](https://docs.astral.sh/uv/) and Python 3.11 or newer
- A PostgreSQL with the pgvector extension, started with docker-compose or Apple's container cli.
- A LLM local server, like oMLX with the bge-small-en-v1.5-8bit model for embedding in 384 dimensions.

## Set up

* Define Variables 
```bash
cp .env.example .env
```

* start Postgres Server on Mac
```bash
uv sync --extra dev
./scripts/start_postgresql.sh          # PostgreSQL + pgvector on localhost:5433, idempotent
container ls
```

Data is kept in a named volume (`streamhouse-ontology-pg-data`), so it survives restarts and container removal. To wipe it and start from an empty database, then rebuild with `streamhouse-build` (it creates the database named by `--db-name` or the URL if it is missing):

```bash
./scripts/start_postgresql.sh --reset
```

With docker-compose the volume is `pgdata`; reset with `docker compose down -v`.

* Starts on other platforms
```sh
uv sync --extra dev
docker compose up -d
```

* Clone a repository with Confluent dbt models or Flink SQL queries. For example, to be able to run this guide do:
```sh
cd ..
git clone https://github.com/jbcodeforce/streamhouse_c360_demo.git
export YOUR_PROJECT=../streamhouse_c360_demo
```

## Build the ontology

`streamhouse-build --dry-run` runs the extractors for the sources you give it, merges them and prints what it found, without touching the database.

`--json` prints the merged ontology (entities, relationships and `flink_metadata`) on stdout, with the summary on stderr, and `-o FILE` writes the same JSON to a file. `-v` shows debug logging. Warnings, such as a missing description or a statement that cannot be parsed, go to stderr and never stop the run. Give only one source to look at just that extractor.

### From dbt models

Reads the `models:` and `sources:` of the YAML files under `model-paths`, and parses each model's `.sql` file (Jinja is rendered away; `ref()` and `source()` are resolved) for lineage and joins. The `flink_metadata` holds the topic, primary key, changelog mode (from `config(with=...)`) and watermark each model declares.

* Dry run to assess everything work
```bash
uv run streamhouse-build --dbt-path $YOUR_PROJECT/pipelines --dry-run --json
```

* Create the ontology, persisted in the database
```bash
uv run streamhouse-build --dbt-path $YOUR_PROJECT/pipelines --db-name c360_ontology
```

  A log file is created named: `streamhouse-ontology.log

* You can verify tables content via
```sh
export ONTOLOGY_DB_URL=postgresql://ontology:ontology@localhost:5433/c360_ontology
./scripts/list_tables.sh
```

### What comes out

Every extractor produces entities and relationships; the dbt and Flink SQL extractors also produce Flink metadata.

Entities are either an `EntityType` (a table, model or record) or a `ValueType` (a column or field), and carry the `source` they came from: `dbt`, `flink` or `schema_registry`.

| Relationship | Meaning | Produced by |
|---|---|---|
| `has_field` | table or record to column; its metadata holds the data type (Flink and Schema Registry) | all |
| `references` | lineage: a model or sink table to each table it reads; a field to a nested record | dbt, Flink SQL, Schema Registry |
| `joins_to` | left table to joined table; metadata has the join type, key pairs and whether it is a temporal join | dbt, Flink SQL |

Ids are stable and encode where an entity came from:

| Source | Table or record | Column or field |
|---|---|---|
| dbt | `dbt:<model>` or `dbt:source:<source>.<table>` | `<table id>.<column>` |
| Flink | `flink:<table>` (lower case) | `flink:<table>.<column>` |
| Schema Registry | `schema_registry:<subject>`, nested `schema_registry:<subject>#<path>` | `<record id>.<field>` |

Flink metadata (primary key, event-time column, watermark expression, changelog mode, topic) is keyed by the table's entity id.

JSON shape of `sql --json` (`dbt` and `schema` omit `flink_metadata`):

```json
{
  "entities": [{"id": "dbt:dim_account_tx_agg",
      "name": "dim_account_tx_agg", "type": "EntityType", "description": "", "source": "dbt", "iri": null}],
  "relationships": [{"id": "...", "source_entity_id": "dbt:dim_account_tx_agg", "target_entity_id":  "dbt:dim_account_tx_agg.account_id", "type": "has_field", "metadata": {}],
  "primary_key": ["order_id"], "event_time_column": "order_time", "watermark_strategy": "order_time - INTERVAL '5' SECOND", "changelog_mode": "append", "topic_name": "orders"}
}
```

iri field is set according to the following rules:

| Source| Table or record IRI  | Column or field |
|:------|:---------------------|:---------------|
| Schema Registry |Avro namespace or Protobuf package, plus the record name, e.g. com.example.Order (just the name if  there is no namespace) | `<record iri>.<field>` |
|dbt model | `dbt:<project name>/<model>`|`<model iri>.<col>`|
|dbt source table |`dbt:<project name>/<schema>` or `<source name>.<table>`|`<table iri>.<col>`|
|Flink  |`flink:<table>`, or `flink:<catalog>.<db>.<table>` when the CREATE names them |`<table iri>.<col>`|

dbt takes the project name from the name in dbt_project.yml, and falls back to the directory name.

--- 

### From Flink SQL file

The extractor understands `CREATE TABLE` (with the Confluent `DISTRIBUTED BY ... INTO n BUCKETS` clause), `CREATE TABLE/VIEW ... AS SELECT` and `INSERT INTO ... SELECT`. `flink_metadata` lists, per table, the topic, primary key, event-time column and changelog mode; a table without a watermark has no event time and is unsafe for temporal joins. `--flink-sql` can be given several times.

* Can be a unique SQL file
```bash
uv run streamhouse-build --flink-sql tests/golden_ontology.sql --dry-run --json
```

* Can be a folder with multiple SQL files:
```sh
uv run streamhouse-build --flink-sql path/to/sql_directory --dry-run --json  
```


### From Schema Registry

```bash
export SCHEMA_REGISTRY_URL=https://psrc-xxxxx.region.provider.confluent.cloud
export SCHEMA_REGISTRY_API_KEY=... SCHEMA_REGISTRY_API_SECRET=...      # or put them in a .env file
uv run streamhouse-build --schema-subject orders-value --schema-subject customers-value --dry-run
```


The URL can also be given with `--registry-url`. Credentials are read from the environment, from a `.env` file found from the working directory upward, or from a file passed with `--env-file`; they are never accepted as command-line arguments. Each subject's latest version is fetched. 

Give one source to see only what its extractor finds; give several to see how they merge.



## Build the ontology

`streamhouse-build` extracts from every source you name, merges them, stores the result in PostgreSQL and embeds it for search. You need Postgresql and the LLM URL and embedding models depployed.

Embeddings come from a model served over an OpenAI-compatible `/embeddings` API (oMLX, vLLM, OpenAI...): set `EMBEDDING_URL` (such as `http://localhost:7999/v1`), `EMBEDDING_MODEL` and, if the server needs one, `EMBEDDING_API_KEY`. Changing the model means rebuilding the database, since vectors of two models cannot be compared. `streamhouse-tools search` needs the same settings.

```bash
cp .env.example .env     # once: local settings (database, embedding server, chat model), git-ignored, found from the working directory upward
uv run streamhouse-build --dbt-path path/to/dbt --flink-sql path/to/sql --schema-subject orders-value
```


Useful options:

| Option | Meaning |
|---|---|
| `--dbt-path DIR` | a dbt project |
| `--flink-sql PATH` | a Flink SQL file or a directory of `*.sql`; repeatable |
| `--schema-subject NAME` | a Schema Registry subject; repeatable; needs `--registry-url` or `SCHEMA_REGISTRY_URL` (credentials as for `extract schema`) |
| `--db-name NAME` | build into this database instead of the one in the URL; created if missing |
| `--db-url URL` | `postgresql://` URL, default `$DATABASE_URL`; `--env-file` reads these variables from a file |
| `--replace` | also delete stored entities that are not part of this build; by default a build only adds and updates, so a partial build never erases earlier work |
| `--no-embeddings` | skip the embedding step; without it the build needs `EMBEDDING_URL` and `EMBEDDING_MODEL` and stops before writing anything when they are missing |
| `--dry-run` | extract and merge, print the result, store nothing (no database needed) |

Combine sources in one build (`--dbt-path`, `--flink-sql` and `--schema-subject` can be given together).

Tables with the same name become one entity, and a Schema Registry record is linked to its table through the Kafka topic. 

At least one source is required. Sources are extracted first, so a failing source stops the build before anything is written; the schema is created or updated automatically. The output shows what each source gave, the merged totals, and any warnings from the merge (dropped relationships, join cycles, temporal joins on tables without event time). Re-running: stored rows are updated, and only entities whose text changed are embedded again.

How sources are merged: tables with the same name (case-insensitive) become one entity, dbt first, then Flink, then Schema Registry, which also links to a table through its Kafka topic (`orders-value` and the Flink table with topic `orders`); columns merge per table; join edges that would close a cycle are dropped and reported.

### From Flink SQL file
```bash
uv run streamhouse-build --flink-sql tests/golden_ontology.sql
```

Run it again and nothing is re-embedded, because no text changed.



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


## Exporting to Apache Ossie

`streamhouse-export` writes the stored ontology, with the enrichments you approved, as an [Apache Ossie](https://github.com/apache/ossie) semantic model, using the `apache-ossie` Python package (installed from git, pinned to a commit, because it is not on PyPI; the document is validated by its models).

```bash
uv run streamhouse-export --name retail                         # YAML to stdout
uv run streamhouse-export --format json -o retail.ossie.json
```

Tables with columns become datasets (source: the Kafka topic, with primary key), columns become fields with Ossie logical types (the event-time column is a time dimension), joins become relationships. What Ossie has no place for (changelog mode, watermark, topic, join type, temporal joins) goes into a `STREAMHOUSE` vendor extension. 

Approved enrichments add synonyms (`ai_context`), improved descriptions, metrics and joins. Sink tables with no known columns are left out.


## When something goes wrong

| Symptom | Cause and fix |
|---|---|
| `uv run` prints nothing and exits 137 | the Python interpreter is being killed (seen with a uv-managed CPython 3.12.13 on macOS); rebuild the environment: `uv sync --extra dev --python 3.11` |
| `error: no database URL` | pass `--db-url` or set `DATABASE_URL` |
| `error: cannot connect to the database` | start it with `./scripts/start_postgresql.sh`; the URL is never echoed because it may hold a password |
| `the ontology database is empty; run streamhouse-build first` | `enrich` and `validate` read what `build` stored |
| `syntax error` on SQL that is valid Flink | the offline parser does not cover `MATCH_RECOGNIZE`, process table functions or `CREATE TABLE ... LIKE`; confirm on a cluster |
| `LLM call failed: Request timed out` | see the notes on small models above |
| enrich shows `nothing to review` | everything proposed was already known, already approved, or below `--min-confidence`; check `warnings` |

## Clean up

```bash
container stop streamhouse-ontology-pg && container rm streamhouse-ontology-pg   # remove the database container
```

To start the ontology over inside the same database, build with `--replace`.

## Known limits

- SQL is parsed with sqlglot and a vendored Flink dialect (`src/streamhouse_ontology/sqlglot_flink`). Process table function arguments (`TABLE t PARTITION BY ...`), `ALTER TABLE` and `EXECUTE STATEMENT SET` are not understood; such statements are skipped with a warning.
- The offline parser behind `validate_flink_sql` does not cover all Flink SQL: `MATCH_RECOGNIZE`, process table functions and `CREATE TABLE ... LIKE` are reported as syntax errors (with a warning that it may be a parser gap).
- Event time is taken only from `WATERMARK FOR`.
- dbt seeds and dbt tests are ignored; a model defined only as a `.sql` file gets an entity without description.
- Joins through a CTE or subquery, `USING` joins, cross joins and non-equi joins are not reported.
- A table defined twice in a Flink script keeps its last definition, with a warning.
