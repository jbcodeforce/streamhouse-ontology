# streamhouse-ontology
bThe goal of this research, is to implement a set of tools to build an ontology of a streaming data platform, a streamhouse, so that LLM agents can write semantically correct Flink SQL.

An agent that only sees table names guesses at joins, event time and keys. This project extracts what is already known about the platform from three places, merges it into an ontology based on [Apache Ossie](https://github.com/apache/ossie), and stores it in PostgreSQL with pgvector so an agent can query it:

| Source | What it knows | Extractor |
|---|---|---|
| dbt project | models, sources, columns, descriptions, lineage, joins | `streamhouse-build --dbt-path` |
| Flink SQL (DDL and DML, or `SHOW CREATE TABLE` output) | tables, columns and types, primary keys, watermarks (event time), changelog mode, topics, joins, lineage | `streamhouse-build --flink-sql` |
| Confluent Schema Registry (Avro, JSON Schema) | records, fields, types, logical types, nullability | `streamhouse-build --schema-subject` |

The design is in [docs/2026-11-18-ontology-design.md](docs/2026-11-18-ontology-design.md), the implementation plan in [docs/2026-11-18-ontology-plan.md](docs/2026-11-18-ontology-plan.md), and the research log in [notes.md](notes.md).

## How it works

The diagrams below presents the methodology:

![](./docs/diagrams/method.drawio.png)

```
 dbt project        Flink SQL (DDL, DML,        Schema Registry
 (models, lineage)  SHOW CREATE TABLE)          (Avro, JSON Schema)
      |                    |                          |
      v                    v                          v
   extractors: three independent ones, run by streamhouse-build
                           |
                           v
                  ontology builder: merge by name, remap ids, drop cycles
                           |
                           v
              PostgreSQL + pgvector  <-- streamhouse-build (store + embed)
                           |
          +----------------+------------------+
          v                                   v
 streamhouse-enrich                      agent tools (Python API)
 LLM drafts joins, synonyms, metrics;    list_concepts, describe_concept, find_join_path,
 you approve, reject or edit             search_semantic, get_table_ddl, validate_flink_sql
                                                   |
                                                   v
                                    streamhouse-validate: golden queries as a CI gate
```

## Quick start

```bash
uv sync --extra dev && ./scripts/start_postgresql.sh
export DATABASE_URL=postgresql://ontology:ontology@localhost:5433/postgres
uv run streamhouse-build --flink-sql tests/golden_ontology.sql        # extract, merge, store, embed
uv run streamhouse-validate --golden-queries tests/golden_queries.json --strict
uv run streamhouse-enrich --only metrics --dry-run                    # needs LLM_URL and LLM_MODEL
```

[docs/USAGE.md](docs/USAGE.md) walks through every step with real output, including the agent tools and the review session.

## Status

Work follows the plan task by task.

| Task | Status |
|---|---|
| PostgreSQL + pgvector schema, `db` helpers | done |
| Ontology data models | done |
| dbt extractor | done |
| Flink SQL extractor | done |
| Schema Registry extractor | done |
| Ontology builder (merge the three sources) | done |
| Storage layer (persist, replace, query, load ontology) | done |
| Embedding pipeline (model served over an OpenAI-compatible API, pgvector similarity search) | done |
| Agent tools (`list_concepts`, `describe_concept`, `find_join_path`, `search_semantic`, `get_table_ddl`, `validate_flink_sql`) | done (Python API; no CLI or MCP server yet) |
| CLI: `streamhouse-build`, `streamhouse-validate` | done |
| Enrichment drafting: LLM agents suggest joins, synonyms and metrics (Python API) | done |
| Human review of suggestions: `streamhouse-enrich` | done |
| Golden-query test harness (30 queries, 11 must-fail cases) | done |
| Documentation: README, [docs/USAGE.md](docs/USAGE.md) walkthrough, research notes | done |
| Export to Ossie documents: `streamhouse-export` | done |

## Setup

You need [uv](https://docs.astral.sh/uv/) and Python 3.11 or newer. PostgreSQL is only needed for the storage tests.

```bash
uv sync --extra dev
uv run pytest                    # storage tests are skipped if PostgreSQL is not running
```

PostgreSQL with pgvector (Apple's `container` CLI), listening on localhost:5433:

```bash
./scripts/start_postgresql.sh    # idempotent: creates, starts or reuses the container
```

Override the port, name, image or credentials with the `PORT`, `NAME`, `IMAGE`, `PG_USER` and `PG_PASSWORD` environment variables. The tests use `TEST_DATABASE_ADMIN_URL` (default `postgresql://ontology:ontology@localhost:5433/postgres`) and create a throwaway database per test.

## Extracting

`streamhouse-build` runs the extractors for the sources it is given, merges them and stores the result. To see what the sources give without a database, add `--dry-run`: it prints per-source counts and the builder's warnings and stores nothing. `--json` prints the merged ontology (entities, relationships and `flink_metadata`) on stdout, with the summary on stderr, and `-o FILE` writes the same JSON to a file. `-v` shows debug logging. Warnings, such as a missing description or a statement that cannot be parsed, go to stderr and never stop the run. Give only one source to look at just that extractor.

### dbt

```bash
uv run streamhouse-build --dbt-path path/to/dbt_project --dry-run --json
```

Reads the `models:` and `sources:` of the YAML files under `model-paths`, and parses each model's `.sql` file (Jinja is rendered away; `ref()` and `source()` are resolved) for lineage and joins. The `flink_metadata` holds the topic, primary key, changelog mode (from `config(with=...)`) and watermark each model declares.

### Flink SQL

```bash
uv run streamhouse-build --flink-sql path/to/script.sql --dry-run --json
uv run streamhouse-build --flink-sql path/to/sql_directory --dry-run --json      # every *.sql underneath
```

Understands `CREATE TABLE` (with the Confluent `DISTRIBUTED BY ... INTO n BUCKETS` clause), `CREATE TABLE/VIEW ... AS SELECT` and `INSERT INTO ... SELECT`. `flink_metadata` lists, per table, the topic, primary key, event-time column and changelog mode; a table without a watermark has no event time and is unsafe for temporal joins. `--flink-sql` can be given several times.

### Schema Registry

```bash
export SCHEMA_REGISTRY_URL=https://psrc-xxxxx.region.provider.confluent.cloud
export SCHEMA_REGISTRY_API_KEY=...
export SCHEMA_REGISTRY_API_SECRET=...
uv run streamhouse-build --schema-subject orders-value --schema-subject customers-value --dry-run --json
```

The URL can also be given with `--registry-url`. Credentials are read from the environment, from a `.env` file found from the working directory upward, or from a file passed with `--env-file`; they are never accepted as command-line arguments. Each subject's latest version is fetched. Protobuf is not supported yet.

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
  "entities": [{"id": "flink:orders", "name": "orders", "type": "EntityType", "description": "", "source": "flink", "iri": null}],
  "relationships": [{"id": "...", "source_entity_id": "flink:orders", "target_entity_id": "flink:customers", "type": "joins_to", "metadata": {"keys": [["customer_id", "customer_id"]]}}],
  "flink_metadata": {"flink:orders": {"entity_id": "flink:orders", "primary_key": ["order_id"], "event_time_column": "order_time", "watermark_strategy": "order_time - INTERVAL '5' SECOND", "changelog_mode": "append", "topic_name": "orders"}}
}
```

## Building the ontology

`streamhouse-build` extracts from every source you give it, merges them into one ontology, stores it in PostgreSQL and embeds it for search.

```bash
cp .env.example .env     # once: local settings (database, embedding server, chat model), git-ignored, found from the working directory upward
uv run streamhouse-build --dbt-path path/to/dbt --flink-sql path/to/sql --schema-subject orders-value
```

| Option | Meaning |
|---|---|
| `--dbt-path DIR` | a dbt project |
| `--flink-sql PATH` | a Flink SQL file or a directory of `*.sql`; repeatable |
| `--schema-subject NAME` | a Schema Registry subject; repeatable; needs `--registry-url` or `SCHEMA_REGISTRY_URL` (credentials as for `extract schema`) |
| `--db-url URL` | `postgresql://` URL, default `$DATABASE_URL`; `--env-file` reads these variables from a file |
| `--replace` | also delete stored entities that are not part of this build; by default a build only adds and updates, so a partial build never erases earlier work |
| `--no-embeddings` | skip the embedding step; without it the build needs `EMBEDDING_URL` and `EMBEDDING_MODEL` and stops before writing anything when they are missing |
| `--dry-run` | extract and merge, print the result, store nothing (no database needed) |

Embeddings come from a model served over an OpenAI-compatible `/embeddings` API (oMLX, vLLM, OpenAI...): set `EMBEDDING_URL` (such as `http://localhost:7999/v1`), `EMBEDDING_MODEL` and, if the server needs one, `EMBEDDING_API_KEY`. There is no local model. The model must produce 384 dimensions (the `vector(384)` column); `bge-small-en-v1.5` does. Changing the model means rebuilding the database, since vectors of two models cannot be compared. `streamhouse-tools search` needs the same settings.

At least one source is required. Sources are extracted first, so a failing source stops the build before anything is written; the schema is created or updated automatically. The output shows what each source gave, the merged totals, and any warnings from the merge (dropped relationships, join cycles, temporal joins on tables without event time). Re-running is cheap: stored rows are updated, and only entities whose text changed are embedded again.

How sources are merged: tables with the same name (case-insensitive) become one entity, dbt first, then Flink, then Schema Registry, which also links to a table through its Kafka topic (`orders-value` and the Flink table with topic `orders`); columns merge per table; join edges that would close a cycle are dropped and reported.

## Validating with golden queries

`streamhouse-validate` checks a file of Flink SQL queries an agent should be able to write against the stored ontology and exits with status 1 if any fails, so it can gate CI.

```bash
uv run streamhouse-validate --golden-queries golden_queries.json     # --db-url or $DATABASE_URL; --strict, --json
```

```json
[
  {"id": "orders_with_customers", "description": "Join orders with customers",
   "sql": "SELECT o.order_id, c.email FROM orders o JOIN customers c ON o.customer_id = c.customer_id",
   "expected_columns": ["order_id", "email"], "entity_references": ["orders", "customers"]}
]
```

The project's own golden queries are the working example: `tests/golden_queries.json` (30 queries covering selects, aggregations, window functions, window table functions, joins, left joins, temporal joins and upsert tables) written against the platform in `tests/golden_ontology.sql`, and `tests/golden_negative_queries.json` (11 queries that must be rejected: temporal joins on tables without event time or key, unknown tables and columns, unknown joins, wrong keys, bad syntax, wrong expected columns). `tests/test_golden_queries.py` builds that ontology with the real extractor and builder, stores it, and runs every query through the validator in strict mode; it also runs both files through `streamhouse-validate`. Extra fields such as `category` and `expect` are ignored by the command.

Only `sql` is required. A query fails on a syntax error, a temporal join on a table without event time, a missing `entity_references` concept, or `expected_columns` that differ from the SELECT's output columns (same order, case-insensitive). Warnings (unknown column, join not in the ontology) are shown but pass unless `--strict` is given.

## Exporting to Apache Ossie

`streamhouse-export` writes the stored ontology, with the enrichments you approved, as an [Apache Ossie](https://github.com/apache/ossie) semantic model, using the `apache-ossie` Python package (installed from git, pinned to a commit, because it is not on PyPI; the document is validated by its models).

```bash
uv run streamhouse-export --name retail                         # YAML to stdout
uv run streamhouse-export --format json -o retail.ossie.json
```

Tables with columns become datasets (source: the Kafka topic, with primary key), columns become fields with Ossie logical types (the event-time column is a time dimension), joins become relationships. What Ossie has no place for (changelog mode, watermark, topic, join type, temporal joins) goes into a `STREAMHOUSE` vendor extension. Approved enrichments add synonyms (`ai_context`), improved descriptions, metrics and joins. Sink tables with no known columns are left out.

## Agent tools

`AgentTools` (in `streamhouse_ontology.agent.tools`) is what an LLM agent calls. Every tool returns JSON-serializable dicts or lists, and unknown names give `found: false` with `did_you_mean` suggestions instead of an exception.

| Tool | Answers |
|---|---|
| `list_concepts(include_fields=False)` | the tables in the ontology (and columns with `include_fields`) |
| `describe_concept(name)` | a table's columns and Flink types, primary key, event-time column, watermark, changelog mode, topic, joins, upstream and downstream tables; for a column name, the tables that have it |
| `find_join_path(a, b)` | the shortest chain of known joins with key columns and a ready `FROM` clause; temporal joins only when safe |
| `search_semantic(query)` | the concepts closest in meaning (needs an `EmbeddingPipeline`) |
| `get_table_ddl(name)` | a `CREATE TABLE` rebuilt from the ontology, with warnings for unknown column types |
| `validate_flink_sql(sql)` | syntax, then names, columns and joins against the ontology; a temporal join on a table without event time is an error |

```python
from streamhouse_ontology.agent.tools import AgentTools
from streamhouse_ontology.embedding.pipeline import EmbeddingPipeline
from streamhouse_ontology.storage import db
from streamhouse_ontology.storage.queries import StorageLayer

conn = db.connect("localhost", 5433, "ontology", "ontology", "postgres")
tools = AgentTools(StorageLayer(conn), EmbeddingPipeline())
tools.find_join_path("orders", "customers")["from_clause"]
```

The ontology has to be in PostgreSQL first; the `streamhouse-build` command that does this is not implemented yet (`tests/conftest.py`, fixture `built_ontology`, shows how the pieces fit together). `validate_flink_sql` takes an optional `explain` hook for checking against a cluster; without it the check is offline.

## Enrichment (drafting)

LLM agents propose what the extractors cannot know: joins between tables, business synonyms and better descriptions, and metrics. `EnrichmentOrchestrator` returns the suggestions for a human to review; `streamhouse-enrich` (below) runs it and does the review.

The model is any OpenAI-compatible endpoint (Ollama, a local MLX server, a cloud API), called through an Agno agent. Configure it in the environment or in the `.env` file (`.env.example` lists every setting; a variable already set in the shell wins over the file):

| Variable | Meaning |
|---|---|
| `LLM_URL` | base URL of the endpoint, for example `http://host:7999/v1` |
| `LLM_MODEL` | model name as the endpoint knows it |
| `LLM_API_KEY` | key, if the endpoint needs one (`OPENAI_API_KEY` is also read) |
| `LLM_TIMEOUT` | seconds one call may take, default 300 |
| `LLM_MAX_TOKENS` | cap on the length of one answer, default 8192; keeps a runaway generation from tying up a local server |
| `LLM_DISABLE_THINKING` | `1` asks the server to skip the reasoning phase of reasoning models (sends `chat_template_kwargs: {enable_thinking: false}`, understood by oMLX and vLLM-style servers; do not set it for cloud APIs that reject unknown fields) |

```python
from streamhouse_ontology.enrichment.llm import config_from_env, make_llm
from streamhouse_ontology.enrichment.orchestrator import EnrichmentOrchestrator

orchestrator = EnrichmentOrchestrator(make_llm(config_from_env()), storage)   # storage: a StorageLayer
drafts = orchestrator.draft_enrichments()          # {"joins": [...], "synonyms": [...], "metrics": [...]}
orchestrator.warnings                              # what was dropped, and why
```

Small local models make mistakes, so every suggestion is checked against the ontology before it is kept: tables and columns must exist, a join must be new and must not close a cycle with the known joins, and a metric must be one aggregate expression over the table's own columns. Anything dropped is listed in `warnings`. Suggestions come back most confident first, each with its reasoning.

The tests use a fake LLM. To try a real model: `RUN_LIVE_LLM=1 LLM_MODEL=<model> uv run pytest tests/test_enrichment_live.py -s`.

## Reviewing enrichments

`streamhouse-enrich` loads the stored ontology, asks the model for suggestions, and walks you through them. Approved suggestions are stored in the `enrichment_metadata` table, marked as human-approved.

```bash
uv run streamhouse-enrich --dry-run                       # print the suggestions, ask nothing, store nothing
uv run streamhouse-enrich --only joins --min-confidence 0.6
```

For each suggestion you see what it says, why, and the model's confidence, then answer `y` (approve), `n` (reject), `e` (edit) or `s` (skip the rest). Ctrl-D or Ctrl-C also stops, and keeps what you approved so far. Editing asks for each field in turn (Enter keeps it) and checks your edit against the ontology: join keys and metric columns must exist and a metric must be one aggregate expression. Edited suggestions are stored with `edited: true`.

| Option | Meaning |
|---|---|
| `--only CATEGORY` | `joins`, `synonyms` or `metrics`; repeatable. Each category costs LLM calls (joins one, the others one per table), so `--only joins` is a quick start |
| `--min-confidence X` | drop suggestions the model is less sure about |
| `--dry-run`, `--json` | print the suggestions (as JSON with `--json`) and stop |
| `--llm-url`, `--model` | override `LLM_URL` and `LLM_MODEL` |
| `--db-url`, `--env-file` | as for `streamhouse-build` |

Suggestions you approved are not shown again on later runs (re-approving updates the stored row), while rejected ones come back. Approving only records the suggestion: it does not change the ontology's joins, descriptions or agent tools yet.

## Results

What was measured, and what was not.

| Check | Result |
|---|---|
| Test suite | all tests pass (storage tests need the PostgreSQL container; two live-LLM tests are opt-in) |
| Golden queries | 30 of 30 valid in strict mode against the ontology built from `tests/golden_ontology.sql`; 11 of 11 bad queries rejected with the expected message |
| Real LLM (oMLX, Ornith-1.5-9B-MLX-8bit) | live test passes: joins 1, synonyms 22, metrics 23 valid suggestions on a 6-table ontology in about 100 s; the filters dropped hallucinated joins (unknown columns) and re-proposed known ones |
| Semantic search | 4 of 6 spot-check queries put the right concept first; paraphrases and undescribed columns (`ts`) are weak |
| Not measured | an agent writing SQL with these tools (the design's 80% target): the golden queries are reference SQL that is validated, there is no LLM-generation evaluation yet |
| Not done | validation against Ossie's JSON schemas (the export loads through the `apache-ossie` models and round-trips); cluster validation (`validate_flink_sql` takes an `explain` hook, no transport is wired); an MCP server (a design non-goal for now) |

## Known limits

- SQL is parsed with sqlglot and a vendored Flink dialect (`src/streamhouse_ontology/sqlglot_flink`). Process table function arguments (`TABLE t PARTITION BY ...`), `ALTER TABLE` and `EXECUTE STATEMENT SET` are not understood; such statements are skipped with a warning.
- The offline parser behind `validate_flink_sql` does not cover all Flink SQL: `MATCH_RECOGNIZE`, process table functions and `CREATE TABLE ... LIKE` are reported as syntax errors (with a warning that it may be a parser gap).
- Event time is taken only from `WATERMARK FOR`.
- dbt seeds and dbt tests are ignored; a model defined only as a `.sql` file gets an entity without description.
- Joins through a CTE or subquery, `USING` joins, cross joins and non-equi joins are not reported.
- A table defined twice in a Flink script keeps its last definition, with a warning.

## Troubleshooting

`uv run` prints nothing and exits with 137: the Python interpreter itself is being killed (seen with the uv-managed CPython 3.12.13 on macOS). Rebuild the environment on another version: `uv sync --extra dev --python 3.11`.

## Layout

```
src/streamhouse_ontology/
  extractors/   dbt, Flink SQL and Schema Registry extractors, shared SQL and schema parsing
  sqlglot_flink/  vendored Flink dialect for sqlglot
  ontology/     dataclasses (Entity, Relationship, FlinkMetadata, Ontology)
  storage/      PostgreSQL schema and connection helpers
  cli/          streamhouse-build, -enrich, -validate, -export, -tools
scripts/        start_postgresql.sh
tests/          pytest suite (run from this directory)
docs/           design, plan and USAGE.md walkthrough
```
