# Developer Practices

This section is for development activities.

## Specs

The [specification document is here.](./SPEC.md). The design is in [docs/2026-11-18-ontology-design.md](docs/2026-11-18-ontology-design.md), the implementation plan in [docs/2026-11-18-ontology-plan.md](docs/2026-11-18-ontology-plan.md), and the research log in [notes.md](notes.md).

## Setup

You need [uv](https://docs.astral.sh/uv/) and Python 3.12 or newer. PostgreSQL is only needed for the storage tests.

```bash
uv sync --extra dev
uv run pytest        # storage tests are skipped if PostgreSQL is not running
```

### PostgreSQL with pgvector

* Apple's `container` CLI), listening on localhost:5433:
```bash
./scripts/start_postgresql.sh    # idempotent: creates, starts or reuses the container
```

Override the port, name, image or credentials with the `PORT`, `NAME`, `IMAGE`, `PG_USER` and `PG_PASSWORD` environment variables. The tests use `TEST_DATABASE_ADMIN_URL` (default `postgresql://ontology:ontology@localhost:5433/postgres`) and create a throwaway database per test.

* Docker:
```sh
# Under project folder
docker compose up -d
```

## Run tests

```sh
uv run streamhouse-build --flink-sql tests/golden_ontology.sql        # extract, merge, store, embed
uv run streamhouse-validate --golden-queries tests/golden_queries.json --strict
uv run streamhouse-enrich --only metrics --dry-run                    # needs LLM_URL and LLM_MODEL
```

### Validating with golden queries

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

The project's own golden queries are the working example: `tests/golden_queries.json` (30+ queries covering selects, aggregations, window functions, window table functions, joins, left joins, temporal joins and upsert tables), and `tests/golden_negative_queries.json` (11 queries that must be rejected: temporal joins on tables without event time or key, unknown tables and columns, unknown joins, wrong keys, bad syntax, wrong expected columns). `tests/test_golden_queries.py` builds that ontology with the real extractor and builder, stores it, and runs every query through the validator in strict mode; it also runs both files through `streamhouse-validate`. Extra fields such as `category` and `expect` are ignored by the command.

Only `sql` is required. A query fails on a syntax error, a temporal join on a table without event time, a missing `entity_references` concept, or `expected_columns` that differ from the SELECT's output columns (same order, case-insensitive). Warnings (unknown column, join not in the ontology) are shown but pass unless `--strict` is given.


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

The ontology has to be in PostgreSQL first.


## Results

What was measured, and what was not: 12/22/2026:

| Check | Result |
|---|---|
| Test suite | all tests pass (storage tests need the PostgreSQL container; two live-LLM tests are opt-in) |
| Golden queries | 30 of 30 valid in strict mode against the ontology built from `tests/golden_ontology.sql`; 11 of 11 bad queries rejected with the expected message |
| Real LLM (oMLX, Ornith-1.5-9B-MLX-8bit) | live test passes: joins 1, synonyms 22, metrics 23 valid suggestions on a 6-table ontology in about 100 s; the filters dropped hallucinated joins (unknown columns) and re-proposed known ones |
| Semantic search | 4 of 6 spot-check queries put the right concept first; paraphrases and undescribed columns (`ts`) are weak |
| Not measured | an agent writing SQL with these tools (the design's 80% target): the golden queries are reference SQL that is validated, there is no LLM-generation evaluation yet |
| Not done | validation against Ossie's JSON schemas (the export loads through the `apache-ossie` models and round-trips); cluster validation (`validate_flink_sql` takes an `explain` hook, no transport is wired); an MCP server (a design non-goal for now) |

## Troubleshooting

`uv run` prints nothing and exits with 137: the Python interpreter itself is being killed (seen with the uv-managed CPython 3.12.13 on macOS). Rebuild the environment on another version: `uv sync --extra dev --python 3.11`.
