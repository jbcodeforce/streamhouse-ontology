# Research notes

## Task 1: project setup and PostgreSQL schema

- Branch `streamhouse-ontology`; nothing committed yet (awaiting review).
- Test database: pgvector/pgvector:pg17 on localhost:5433, started with Apple `container`:
  `scripts/start_postgresql.sh` (idempotent; wraps `container run` with the pgvector image).
  `docker-compose.yaml` describes the same service. Colima could not reach Docker Hub (outbound 443 blocked in the VM); Apple `container` pulled fine.
- Tests skip (not fail) when Postgres is unreachable; override with `TEST_DATABASE_ADMIN_URL`.
- Deviations from the plan:
  - `db.migrate(conn, schema_sql_path=SCHEMA_PATH)` and the `_fetch_*`/`_execute` helpers take `conn` first; the plan's signatures omitted it, which cannot work.
  - `db.connect` returns an autocommit connection.
  - ids are TEXT (plan examples use "1", "dbt_1", "e_orders"), not UUID/serial.
  - `enrichment_metadata` has a CHECK that exactly one of entity_id / relationship_id is set.
  - Extra dependencies added up front: pgvector, openai, sqlglot, pyyaml, requests, python-dotenv.
  - CLI entry points in `[project.scripts]` point at modules that do not exist until Task 10/12.

## Decision: FlinkMetadata keying

Inside the ontology and DB, FlinkMetadata is keyed by entity id. The Flink SQL extractor returns it keyed by table name (`entity_id` holds the name); `OntologyBuilder` resolves names to ids and drops unmatched ones with a warning. Documented in the plan (Task 2, Task 4).

## Task 2: ontology models

- Rulings: `metadata` defaults to an empty dict (default_factory) instead of None, matching the NOT NULL `'{}'` column; `iri`, `event_time_column`, `watermark_strategy`, `topic_name` are typed `str | None`.
- The plan lists `EntityType`/`ValueType` as produced symbols; they are the two values of `Entity.type`, exposed via the `EntityKind` Literal alias (plus `RelationshipType`, `ChangelogMode`, `EntitySource`).

## Decision: Ossie Pydantic models

`apache/ossie` ships `apache-ossie` (python/, Pydantic v2, 0.3.0.dev0), not on PyPI, semantic-model layer only (datasets, fields, metrics, relationships). No Pydantic classes for the ontology layer (JSON schema only). We keep our internal dataclasses and add an export step as Task 15 in the plan, using a git dependency added at that time.

## Task 3: dbt extractor

- Entities: YAML `models:` and `sources:` (ids `dbt:<model>`, `dbt:source:<src>.<table>`, columns `<id>.<col>`). Missing descriptions keep the entity with "" and warn (embedding falls back to the name); malformed YAML files/entries are skipped with a warning.
- Lineage: model `.sql` files are rendered (ref()/source() -> quoted placeholders, config and control blocks dropped, other `{{ }}` -> null) and parsed with sqlglot (`flink` dialect, see below). `extractors/sql_lineage.py` holds the pure SQL analysis (tables, equi-joins) so Task 4 reuses it instead of duplicating it.
- Relationships: `references` (model -> upstream, from every table read, CTEs/subqueries looked through) and `joins_to` (left table -> joined table, metadata: model, join_type, keys). Joins involving a CTE/subquery, CROSS/non-equi/USING joins are not reported.
- SQL-only models (no YAML entry) get an entity with a warning. Seeds and dbt tests are ignored.
- Known limits: two-branch Jinja (`{% if %}...{% else %}` with two selects) does not parse -> lineage skipped with a warning (tenant_route_dml in the order_pipeline project); a repeated join of the same pair keeps only the first one's keys.
- Smoke test on flink-ptf-multitenant-debezium-spanout/sql/order_pipeline: 11 entities, mt_orders_denormalized -> 2 source tables resolved. (`streamhouse_c360_demo` is not in this repo.)

### Flink sqlglot dialect (vendored)

`src/streamhouse_ontology/sqlglot_flink/` is a vendored copy of the author's dialect from jbcodeforce/migration-to-flink-skills (flink-skill-common/harness, commit cc5a359ec617); it is not installable from there (not on PyPI, heavy deps, Python >= 3.12). It adds WATERMARK FOR, METADATA columns and `TABLE(...)` window TVFs to the Spark dialect; plain `spark` could not parse Flink DDL with a watermark or a window TVF. `sql_lineage` now defaults to `flink`, collects the input tables of table functions (previously returned an empty name), and flags temporal joins (`JoinInfo.temporal`). sqlglot lower bound raised to 30 (the dialect imports `sqlglot.parsers.spark`). Later: extract it into a standalone package both repos depend on.

## CLI: streamhouse-extract

Typer app (`cli/extract.py`, entry point `streamhouse-extract`), one subcommand per source: `dbt` now; `sql` (Task 4) and `schema` (Task 5) will follow. Shared output helpers in `cli/common.py` (summary, JSON, `--output`, warnings to stderr, `-v` for debug).

    uv run streamhouse-extract dbt <project> [--json] [-o out.json] [-v]

## Task 4: Flink SQL extractor

- (Superseded, see "Flink entities" below.) `FlinkSqlExtractor().extract(sql_text) -> (relationships, flink_metadata)` keyed by table name.
- DDL: primary key (inline or table-level), `WATERMARK FOR col AS expr` -> event_time_column + watermark_strategy (expression text), `changelog.mode` (append/upsert/retract; `upsert-kafka` connector implies upsert; unknown values warn and fall back to append), topic (`topic` option; table name when connector is absent or `confluent`, since a Confluent Cloud table name is its topic).
- Statements: CREATE TABLE/VIEW ... AS SELECT and INSERT INTO ... SELECT give `references` (sink -> upstream) and `joins_to` (left -> right; metadata statement, join_type, keys, temporal). A CREATE TABLE with its own schema and AS SELECT gives both. SET/SHOW/plain SELECT are ignored; unparseable statements warn and are skipped (script split with `sql_lineage.split_statements`, which ignores `;` in strings and comments).
- `changelog_mode` gained `retract` (models, schema.sql CHECK, storage test).
- Confluent `DISTRIBUTED [BY [HASH](cols)] INTO n BUCKETS` is stripped before parsing (dialect cannot parse it; carries nothing for the ontology).
- Vendored dialect gets one local change: `ROW<...>` struct types (Debezium envelope columns, `CAST(... AS ROW<...>)`). Upstream the same change to migration-to-flink-skills, otherwise keep the delta when re-syncing (noted in the file header).
- Tests live in `tests/test_flink_sql_extractor.py` (plan said test_extractors.py, which is already large).
- Smoke test on flink-ptf-multitenant-debezium-spanout/sql/cc-flink: 4 tables with metadata, 3 `references`; those demo tables declare no watermark, so all are reported "unsafe for temporal joins". The PTF `TABLE t PARTITION BY ...` argument syntax (07_dml_denormalized_orders_with_ptf.sql) does not parse and is skipped with a warning.
- Not covered: ALTER TABLE, EXECUTE STATEMENT SET, event time from anything but WATERMARK. Flink DDL columns do not become entities (dbt and Schema Registry provide them).
- CLI: `uv run streamhouse-extract sql <file-or-dir> [--json] [-o out.json]` (summary lists per-table topic, pk, event time, changelog, flags tables without event time).

### Task 4 follow-up: first real-world run

- `streamhouse-extract sql` produced no output on the user's machine: the uv-managed CPython 3.12.13 (`~/.local/share/uv/python/cpython-3.12.13-macos-aarch64-none`) is killed on startup (exit 137, no output; 3.12.12, 3.11.15 and system python run), so every `uv run` in a venv built on it died silently. Rebuilt the venv with `uv sync --extra dev --python 3.11`.
- Real bug found with flink-studies `04-joins/order-product-join`: `distributed by(order_id) into 1 buckets` (no space after BY) was not stripped, so the whole CTAS fell back to an unsupported Command. Fixed in `_DISTRIBUTED`; regression test uses that statement.
- Two files defining the same table (`ddl.orders.sql` and the watermarked `ddl.orders_wm.sql`) silently overrode each other; now logs a warning and keeps the last definition.

### Flink entities (revises the keying decision)

The Flink extractor now emits entities, so `streamhouse-extract sql --json` is self-contained and a Flink-only ontology (SPEC.md: results of `SHOW CREATE TABLE`) has tables and columns:

- `extract(sql_text) -> (entities, relationships, flink_metadata)`. Tables seen anywhere (DDL, CTAS/INSERT sinks, upstreams, join sides) are EntityTypes `flink:<table>` (lower-cased key, name as first seen, description from the table COMMENT); DDL columns are ValueTypes `flink:<table>.<column>` with `has_field` edges whose metadata holds `data_type` and descriptions from column COMMENTs.
- Relationship endpoints and `FlinkMetadata` keys/`entity_id` are those ids. This supersedes "keyed by table name": the builder has to remap ids for every source when it dedupes by name anyway.
- `Entity.source` gained `"flink"` (models, schema.sql CHECK; an existing dev DB needs its schema re-created).
- Data types are the original text (`TIMESTAMP(3)`, `ROW<id BIGINT, tags ARRAY<STRING>>`, multi-line types collapsed to one line), not sqlglot's rendering: sqlglot's Spark base maps TIMESTAMP to TIMESTAMPTZ, drops precision and renders ROW as STRUCT. Source offsets of the column identifiers locate the type; it ends at the first top-level constraint keyword, comma or closing parenthesis. Computed columns get `data_type: None`.
- A table defined twice keeps only the last definition's columns and metadata (with a warning).
- Topic fallback keeps the table name's case (Kafka topics are case-sensitive).

## Task 5: Schema Registry extractor

- `SchemaRegistryExtractor(url, api_key=None, api_secret=None).extract(subject) -> (entities, relationships)` (plan's test shape: constructor takes the URL). Latest version via `GET /subjects/<subject>/versions/latest` with basic auth; HTTP/connection/malformed responses raise `SchemaRegistryError` (CLI prints `error: ...`, exit 1). Avro (default) and JSON Schema; Protobuf and non-record schemas are skipped with a warning.
- Parsing is split from HTTP: `schema_types.py` normalizes Avro and JSON Schema into `SchemaRecord`/`SchemaField`, with a Flink SQL type per field (`flink_type`; primitives, logical types such as decimal(p, s) -> `DECIMAL(p, s)` and timestamp-millis -> `TIMESTAMP_LTZ(3)`, arrays, maps, enums, fixed, nested records as `ROW<...>`). Multi-type unions and unresolved named types get `None`. Recursive Avro types and recursive JSON `$ref`s stop expanding instead of looping; later uses of an earlier named Avro record are resolved.
- Ids: `schema_registry:<subject>` (record), `.<field>` (fields), `#<path>` for nested records, which are separate EntityTypes with `has_field` edges; the holding field gets a `references` edge to them (metadata `container`: array/map/None). has_field metadata: `data_type` (source wording), `flink_type`, `nullable`, `logical_type`.
- Linking to the other sources is for the builder (Task 6): the id encodes the subject, `subject_topic()` gives the topic (`orders-value` -> `orders`), which matches `FlinkMetadata.topic_name`; the record name (`Order`) usually does not match the table name (`orders`). Nested record entities from different fields can share a name (Debezium `before` and `after` are both `Value`), so the builder should only merge top-level entities (ids without `#`) by name.
- CLI: `streamhouse-extract schema <subject>... [--url] [--env-file] [--json] [-o]`. Credentials only from `SCHEMA_REGISTRY_API_KEY` / `SCHEMA_REGISTRY_API_SECRET` (environment, `.env` in the working directory or `--env-file`), never as arguments. The variable names are my choice; `~/.confluent/.env` was not read (pass it with `--env-file` if its names match).
- Not done: Avro schema references across subjects (named types from another subject keep only their name), Protobuf, listing subjects.
- Checked end to end against a local fake registry over real HTTP (Debezium-style envelope with nullable nested records and logical types).
- README.md started: purpose, setup, the three extract commands, output model, limits.

## Task 6: ontology builder

- `OntologyBuilder().merge(**sources) -> Ontology` with `.warnings` (dropped or doubtful items) and `.merges` (merge decisions) of the last call. Rules are in the module docstring; the decisions taken with the user: merge top-level entities by lower-cased name; Schema Registry records link through topic first (`subject_topic` against Flink `topic_name`), then record name, then topic equal to a table name; first source (dbt, Flink, Schema Registry) wins id, name and source while empty descriptions are filled; `joins_to` edges that close a directed cycle are dropped and flagged, lineage cycles are left alone.
- Refinements while building: (1) entities of the same source are never merged, otherwise a dbt model and a same-named dbt source would collapse and their lineage edge become a self-loop; if a table matches several candidates the first is used with a warning. (2) Columns merge per merged table (`(table, column)`), nested Schema Registry records (`#` in the id) never merge. (3) Relationships with an unknown endpoint are dropped with a warning (the store has foreign keys); self-loops after remapping are dropped silently; duplicates collapse (a `joins_to` is a duplicate only if its key pairs match too) and merge metadata, first value winning unless it is None. (4) Reverse joins between the same two tables count as a cycle (a 2-cycle) and the later one is dropped, losing its key pairs. (5) Temporal joins whose tables lack an event time, or whose right table lacks a primary key, are reported in `warnings` (Review Focus item 3).
- Not built: conflicting primary keys across sources. Only Flink supplies primary keys today, so no conflict can arise; revisit if dbt tests (`unique`) or Schema Registry key schemas start supplying them.
- Plan test replaced: it passed bare names as endpoints and no Flink entities, which predates the extractors. The new tests include an end-to-end one with the three real extractors.
- Smoke test (this repo's dbt project plus its cc-flink SQL): 43 input entities become 41, the two dbt sources merge with their Flink tables and take their Flink metadata, no warnings.
- No CLI command yet (decided: waits for Task 10 `streamhouse-build`).

## Task 7: storage layer

- `StorageLayer(conn)` in `storage/queries.py`. `persist_ontology` upserts entities, relationships and Flink metadata by id in one transaction (a foreign-key violation rolls everything back, tested). `replace_ontology` = persist, then delete rows missing from the new ontology, in one transaction: unlike delete-then-insert it keeps enrichment suggestions (human approvals) and embeddings of surviving entities; removed entities take theirs with them (cascade). `delete_ontology` truncates all five tables, enrichment included, so it is for tests and explicit resets.
- Reads: `query_entity(name)` (case-insensitive, EntityType preferred), `query_entities(name)`, `query_all_entities(type=None)` (by name), `query_relationships(entity_id)` (source or target), `query_all_relationships`, `query_flink_metadata`, `query_all_flink_metadata`, `load_ontology` (needed by Task 12, which starts from the stored ontology).
- Schema: `ontology_entities.iri` added (the dataclass had it, the table did not); `ALTER TABLE ... ADD COLUMN IF NOT EXISTS` so databases from Task 1 migrate.
- Round trip is exact: tests persist and reload both a hand-made ontology and one built by the real extractors and builder (conftest fixture `built_ontology`); also checked on this repo's dbt project plus cc-flink SQL (41 entities, 38 relationships, 4 Flink metadata rows, identical after two `replace_ontology` calls).
- Embeddings are not written here (Task 8 owns `ontology_embeddings`); a changed description leaves a stale embedding until the pipeline reruns.

## Task 8: embedding pipeline

- `EmbeddingPipeline(model="sentence-transformers/all-MiniLM-L6-v2", encoder=None)` in `embedding/pipeline.py`. The model loads on first use (importing sentence-transformers pulls in torch); `encoder` replaces it so unit tests run offline with a deterministic fake. Vectors are normalized and must be 384-dimensional (`ValueError` otherwise, nothing stored).
- Text per entity (`embedding_text`): the name split into words (`order_id` -> `order id`, `customerEmail` -> `customer Email`, `$rowtime` -> `rowtime`) plus `: description` when there is one, the words alone otherwise (Review Focus item 4: a description-less column is still embedded and found by search; tested with both the fake encoder and the real model). Differs from the plan (`name + " " + description`) in the humanized name and the colon.
- `embed_and_store` encodes everything in one batch, skips entities whose stored `description_text` equals the new text (fixes the stale-embedding gap noted in Task 7: rerun after `replace_ontology` and only edited entities are re-encoded) and returns the count. The write is atomic and needs the entities to exist (foreign key).
- Storage: `upsert_embeddings`, `query_embedding_texts`, `query_embedding`, `query_similar_embeddings(vector, limit=5) -> [(Entity, similarity)]` (cosine, 1.0 = same direction). Vectors go in as `'[...]'::vector` text, so the `pgvector` Python package, declared in pyproject since Task 1, was dropped as unused.
- Real-model tests run when the model can be loaded and skip otherwise (first load downloads about 90 MB into the Hugging Face cache; about 45 s here).
- Checked on this repo's demo ontology (41 entities embedded, 0 on rerun): "which tenant does an order belong to" finds the order and tenant columns, "denormalized orders table" finds the dbt model.
- Known limit: a column's text does not mention its table, so `tenant_id` of different tables look alike in search results and the agent must use the entity id. Fix idea (not done): give `embed_and_store` the relationships and embed columns as "<column words> of <table>: <description>".

## Task 9: agent tools and validator

- `AgentTools(store, embedding=None, explain=None)` in `agent/tools.py`; the validator is a pure function in `agent/validator.py`. Tools return JSON-serializable dicts/lists (tested with `json.dumps`), docstrings are the tool descriptions, unknown names answer `found: False` plus `did_you_mean` (difflib over entity names).
- `list_concepts` lists tables only (`include_fields` adds columns). `describe_concept` returns a table's columns (flink_type, nullable, in declaration order), key, event time, watermark, changelog, topic, `temporal_join_safe` (event time and primary key present), joins (keys always from the described table's point of view), upstream/downstream lineage; a column name returns the tables that have it.
- `find_join_path`: breadth-first over `joins_to` edges taken as undirected; per hop keys (swapped when walked backwards), join type, `temporal`, `alternatives` (other edges between the same pair; regular joins are preferred over temporal ones). A temporal hop is unsafe if the probing table has no event time, the versioned table has no event time or primary key, or the join is walked against its direction; then `safe` is false, `problems` says why and no `from_clause` is generated (Review Focus item 3). Safe paths come with a `FROM ... JOIN ...` clause (temporal: `FOR SYSTEM_TIME AS OF`); tests check that clauses validate cleanly.
- `get_table_ddl` rebuilds `CREATE TABLE` (columns in declaration order, comments, primary key, watermark, `changelog.mode` when not append, a `-- Kafka topic:` line when the topic differs from the table name, `$rowtime` declared `METADATA VIRTUAL`). Unknown column types become STRING with a warning. Test: the DDL read back by the Flink extractor gives the same key, event time, changelog mode and column types.
- `validate_flink_sql` -> `{valid, errors, warnings, checked}`. Errors: syntax (with statement number, line, column), temporal join on a table without event time or a right side without primary key, cluster errors. Warnings: unknown tables (tables created in the same script and CTEs are known), `alias.column` not in a known table, joins not in the ontology or with other keys than it knows, unsupported statements. `explain(sql) -> list[str]` is the cluster hook; if it raises the result degrades to offline with a warning (Review Focus item 5), and it is not called for SQL that does not parse. No `FLINK_ENDPOINT` variable: an environment variable that does nothing is misleading, and no transport (confluent-sql, REST, SQL gateway) is chosen yet.
- Parser gaps (checked): `MATCH_RECOGNIZE`, process-table-function arguments (`TABLE t PARTITION BY ...`) and `CREATE TABLE ... LIKE` are syntax errors in the vendored dialect, so valid Flink SQL using them is reported invalid; the result then carries a warning saying it may be a parser gap. `MATCH_RECOGNIZE` matters for CEP demos: extending the dialect is the fix.
- Supporting changes: `ontology_relationships.seq` (insertion order, so columns keep their declaration order; `ADD COLUMN IF NOT EXISTS` migrates older databases; reads now order by seq); `StorageLayer.query_entities_by_ids`; the Flink extractor writes `flink_type` (= the DDL type) next to `data_type` on has_field edges, so `flink_type` means the Flink SQL type for every source (Schema Registry maps its types into it); `strip_confluent_clauses` moved to `sql_lineage` and is shared; the builder no longer collapses a regular and a temporal join of the same tables and keys (the first one used to win and the temporal capability was lost).
- Checked on this repo's demo ontology with the real embedding model: regenerated `mt_orders` DDL keeps `ARRAY<ROW<...>>` and the composite key; search for "which tenant owns the order" finds the order and tenant columns; the validator flagged a column missing from a CDC table.

## Task 10: streamhouse-build and streamhouse-validate

- `streamhouse-build` (`cli/build.py`): `--dbt-path`, repeatable `--flink-sql` (files or directories) and `--schema-subject`, `--registry-url`, `--db-url` (or `$DATABASE_URL`), `--env-file`, `--replace`, `--no-embeddings`, `--dry-run`, `-v`. Order: resolve the database URL (fail early), extract every source (a failing source stops the build before anything is written; checked), merge, print per-source and merged counts plus the builder's warnings, then connect, migrate, store and embed. The builder's own log lines are silenced unless `-v` because the summary lists them.
- Decisions: the default is `persist_ontology` (add and update), `--replace` is `replace_ontology`. A build with fewer sources than the last one would otherwise wipe what the others stored; the plan did not say. A single `--dbt-path` (dbt ids are `dbt:<model>`, so two projects would collide). Embedding is on by default, `--no-embeddings` skips it; a rerun re-embeds only changed text (checked: 41 entities, then 0).
- `streamhouse-validate` (`cli/validate.py`): `--golden-queries`, `--db-url`/`$DATABASE_URL`, `--strict`, `--json`. PASS/FAIL line per query with its errors (`-`) and warnings (`~`), `N/M passed`, exit 1 on any failure; an empty or unmigrated database is reported as "run streamhouse-build first".
- `agent/golden.py` holds the golden file format, `load_golden_queries`, `check_golden_query`, `run_golden_queries` so Task 13's pytest harness reuses them. A query passes when `validate_flink_sql` has no errors, every `entity_references` concept exists and `expected_columns` equals the SELECT's output names (same order, case-insensitive; with `*` it cannot be checked and warns); `--strict` makes warnings fail.
- Shared CLI helpers moved to `cli/common.py` (`fail`, `read_sql_files`, `registry_extractor`, `extract_subjects`, `resolve_db_url`, `open_database`); `streamhouse-extract schema` and `sql` use them. `open_database` never echoes the URL (it may hold a password; tested). `db.connect_url` added. Tests use new fixtures `db_url`, `populated_url`, `sample_sources`, `tools` (conftest) and `fakes.build_ontology`.
- Parse-error messages are now one line: sqlglot appends a multi-line, ANSI-coloured excerpt, which flooded the `build` output (seen on the demo project's two-branch Jinja model); the validator also replaces `<Token ...>` reprs with the token text.
- Checked end to end through the installed entry points on a throwaway database with the demo sources and the real model: build, build again (0 re-embedded), validate (2 of 3 passed, exit 1).
- Still declared but missing: `streamhouse-enrich` (Task 12).

## Task 11: enrichment agents

- Package `src/streamhouse_ontology/enrichment/` (not the plan's root `workflows/`, which the wheel does not ship and `streamhouse-enrich` could not import once installed): `llm.py`, `models.py`, `context.py`, `joins_agent.py`, `synonyms_agent.py`, `metrics_agent.py`, `orchestrator.py`.
- LLM: `StructuredLLM.ask(prompt, schema)` is the only thing agents depend on (tests use `tests/fakes.FakeLLM`). `AgnoLLM` builds an Agno `Agent(model=OpenAILike(...), output_schema=schema, use_json_mode=True, telemetry=False)` per ask: JSON mode because OpenAILike has no native structured output, telemetry off so nothing is sent to Agno. Answers are accepted as parsed objects, dicts or text; text may carry `<think>` blocks, code fences or chatter. Anything else raises `LLMOutputError`, transport failures `LLMError`; agents catch these per call. Config: `LLM_URL`, `LLM_MODEL`, `LLM_API_KEY` (or `OPENAI_API_KEY`), key never in a repr. The plan's `lm_client.chat.completions.create` shape is replaced by this seam.
- Orchestration is plain Python, not an Agno `Workflow`: three independent calls, nothing to coordinate. One agent failing does not stop the others; `orchestrator.warnings` collects what was dropped. Suggestions come back most confident first. Storage is optional (only to load the ontology).
- Validation is where the value is, since 9B-class local models hallucinate: joins need existing tables and columns, no self joins, new (not already known, in either direction), not a duplicate (the most confident wins), and must not close a directed cycle with known plus already accepted joins (Review Focus item 2: suggested joins that would loop are dropped and reported, never offered); confidence is clamped to [0, 1], NaN dropped, `min_confidence` filters. Synonyms: unknown columns dropped, descriptions equal to the current one and synonyms equal to the name or repeated are removed, suggestions that add nothing are dropped. Metrics: the definition must parse as ONE aggregate expression (no subqueries, no second statement) over columns of that table (qualified or not), unknown dimensions are removed, duplicate names keep the most confident.
- Prompts: joins see every table with columns (name, type, description, primary key) plus the known joins; if that exceeds `max_prompt_chars` the tables are split into batches and joins across batches are not suggested (a warning says so). Synonyms and metrics run per table. Tables without columns are skipped.
- `Suggestion(type, entity, entity_id, detail, reasoning, confidence)` with `to_dict()`; Task 12 stores `to_dict()` in `enrichment_metadata.suggestion` with `entity_id`.
- `ontology/graph.shortest_path` replaced the two private copies in the builder and the agent tools.
- Metrics are single-table by design (definition over one table's columns); cross-table metrics would need the join path and are not attempted.
- Live test `tests/test_enrichment_live.py` runs only with `RUN_LIVE_LLM=1` (shape and validity assertions, never content).

### Task 11 follow-up: first contact with a real model (oMLX, Ornith-1.5-9B-MLX-8bit)

- Reachable with a bearer key (`GET /v1/models` 200); an unauthenticated request gets 401.
- Ornith is a reasoning model: with `max_tokens` 60 it spent 56 tokens on hidden reasoning and returned `content` cut at `{"`. The first request also waited 28 s for the first token (cold start). `chat_template_kwargs: {"enable_thinking": false}` removes the reasoning (0 reasoning tokens, 0.2 s for a tiny reply); `reasoning_effort: "low"` did not. Now `LLM_DISABLE_THINKING=1`.
- Bugs found and fixed: Agno does not raise on a failed call, it returns a `RunOutput` with `status == RunStatus.error` whose content is the error text ("Request timed out."), which the adapter reported as an unparseable answer; it is now an `LLMError`. Calls had no timeout setting or token cap: `LLM_TIMEOUT` (default 300) and `LLM_MAX_TOKENS` (default 8192) were added, one retry at most.
- Two aborted live runs (a client timeout, then a stopped task) left the server unresponsive afterwards, including `/v1/models`, most likely still generating requests that had no token cap on a single-threaded server. Nothing more was sent to it after that. The live test therefore has not passed yet; run `RUN_LIVE_LLM=1 LLM_URL=... LLM_MODEL=Ornith-1.5-9B-MLX-8bit LLM_API_KEY=... LLM_DISABLE_THINKING=1 uv run pytest tests/test_enrichment_live.py -s` once the server is back.

## Task 12: streamhouse-enrich and the review loop

- `streamhouse-enrich` (`cli/enrich.py`): loads the stored ontology (error "run streamhouse-build first" when empty), drafts with `EnrichmentOrchestrator`, hides what was already approved, then either prints (`--dry-run`, `--json`) or reviews and stores. Options `--only` (repeatable, validated), `--min-confidence`, `--llm-url`, `--model`, `--db-url`, `--env-file`. LLM configuration is checked before any call; the database URL resolution loads the env file first, so `LLM_*` can live in the same `.env`.
- Review (`enrichment/review.py`, `InteractiveReviewer`): `y`/`n`/`e`/`s`, forgiving input, anything else is asked again. EOF or Ctrl-C ends the review and returns what was approved so far (the CLI stores it, so an interrupted session loses nothing). `s` skips the rest. Display shared with `--dry-run` via `describe_suggestion`.
- Edit (`e`): field by field, Enter keeps the current value, an invalid value is explained and asked again. Joins: keys as `a=b, c=d`, each column must exist in its table. Synonyms: description and a comma list. Metrics: name, description, definition (checked with `metric_problem`, now a public function of the metrics agent), dimensions (must be columns of the table). The edited copy gets `detail["edited"] = True`; the original suggestion is untouched. Without an ontology (reviewer built with neither ontology nor storage) edits are taken as typed.
- Storage: `persist_enrichments(suggestions, approved=True)` inserts into `enrichment_metadata` with `human_approved` and `approved_at`; the new `fingerprint` column plus a unique index on (entity_id, suggestion_type, fingerprint) makes re-approval an update. The fingerprint is what a suggestion says, not how it is worded: a join's target and key pairs (order, case ignored), a metric's name (case ignored), nothing for synonyms (one per entity). `query_enrichments()` returns the approved ones as `Suggestion`s. Schema migrates older databases (`ADD COLUMN IF NOT EXISTS`).
- Decisions: rejected suggestions are not stored, so they come back on the next run (cheap to reject again, and nothing to clean up); approving does not apply anything to the ontology (no new `joins_to` edge, description or tool output): that is a separate step the plan does not describe. `EnrichmentOrchestrator.draft_enrichments(ontology, only=...)` was added for `--only`.
- Real model check (oMLX, Ornith-1.5-9B-MLX-8bit, thinking off, 2048 token cap): built the demo ontology, `streamhouse-enrich --only joins --dry-run` took 33 s and returned plausible joins (tenant_id/order_id keys between the denormalized and the Flink orders tables, `transaction_id` to `mt_transaction_events.id`) and 5 dropped suggestions with unknown columns. The live adapter test passes (3.9 s). 
- Observed model quirks: the model sometimes writes "confidence: 0.9" at the end of its reasoning text; a join on a ROW column (`mt_orders_cdc.transaction = mt_transaction_events.id`) passes validation because the column exists (nested fields are not modelled).

- Full live test (`tests/test_enrichment_live.py`, all three agents, Ornith-1.5-9B-MLX-8bit on oMLX, thinking off, 2048-token cap, server moved to a new address meanwhile, only `LLM_URL` changed): 2 passed in 101 s. On the 6-table test ontology the model produced 1 join, 22 synonym and 23 metric suggestions that survived validation, plus one dropped (it named the table `islands` as a column). So all three agents work against a real model; quality of the suggestions has not been assessed beyond validity.

## Task 13: golden query harness

- `tests/golden_ontology.sql`: eight tables (upsert dimensions `customers`, `regions`, `products`, `rates`; append tables `orders`, `order_items`, keyless `page_views`; `audit_log` with neither key nor event time; `regions` has a key but no event time) plus INSERT pipelines that establish the joins (including a regular and a temporal customer join, and a temporal rates join). The fixture itself must build without builder warnings (asserted).
- `tests/golden_queries.json`: 30 queries with `category`, `expected_columns` and `entity_references`: selects (incl. CTE), aggregations, OVER window functions and Top-N, window table functions (TUMBLE, HOP, CUMULATE), inner and left joins (three-way, reversed direction), temporal joins (inner and left), upsert tables, INSERT ... SELECT. All 30 passed on the first run in strict mode (warnings fail), so the vendored Flink dialect and the validator handle all of these constructs.
- `tests/golden_negative_queries.json`: 11 queries that must fail strict validation, each with the message fragments expected (`expect.errors` or `expect.warnings`): temporal join with a versioned table lacking event time or key and with a probing table lacking event time, unknown table, unknown column, unknown join, join on the wrong keys, syntax error, empty script, wrong output columns, missing `entity_references` concept. Without `--strict` only the errors block (checked for unknown table vs syntax error).
- `tests/test_golden_queries.py`: one parametrized test per query (a failure names the query), file sanity tests (>= 20 unique ids, the plan's categories covered), a check that the validator really consulted the ontology, a check that a query that stops being true is caught, and both files run through `streamhouse-validate` (exit 0 for the positive file with `--strict`, exit 1 and 0 passed for the negative one). Uses the new module-scoped `module_db_url` fixture (one database for the whole module, built once); `conftest.temporary_database` is shared with `db_url`.
- Skipped from the plan: the optional run against `streamhouse_c360_demo` (not in this repository). Cluster validation still needs a transport decision.

## Task 14: documentation, and summary of the research

- `docs/USAGE.md` is a walkthrough built from real runs of every command on a throwaway database with the repository's own sample data (`tests/golden_ontology.sql`), including the agent tools, the semantic-search quality table, the enrichment dry-run and a real review session. The README gained the architecture diagram, a quick start and a results table that separates what was measured from what was not. The repo-level `README.md` has a section for this project (AGENTS.md workflow step).
- Real-model run for the guide exposed three problems, all fixed with tests: small models interleave stray strings in JSON lists (now dropped, so valid entries survive); Agno logs multi-line pydantic dumps for every failed parse (silenced unless `-v`); the embedding model prints a "Loading weights" bar (disabled).

### Key decisions

- Three independent extractors with ids that encode their origin (`dbt:`, `flink:`, `schema_registry:`), merged by name in one place (the builder), with same-source entities never merged and Schema Registry records linked through the Kafka topic.
- One vendored Flink dialect for sqlglot (with a local `ROW<...>` fix) rather than regexes; original type text kept for DDL fidelity.
- PostgreSQL + pgvector only; vectors passed as text, no driver adapter; embeddings recomputed only when the text changes.
- Everything an LLM says is validated against the ontology before a human sees it; approvals are recorded, not applied.
- Strict TDD: tests first, a real database in the tests, a fake LLM at one seam (`StructuredLLM.ask`) plus opt-in live tests.

### Challenges

- Parser coverage of Flink SQL (`ROW<...>`, `DISTRIBUTED BY`, window TVFs); `MATCH_RECOGNIZE`, process table functions and `CREATE TABLE ... LIKE` remain unsupported.
- Small and reasoning LLMs: long hidden reasoning, no token cap on a single-threaded server (it blocked for minutes), malformed JSON, hallucinated columns, varying answers per run.
- Search quality depends on descriptions; paraphrases of undescribed columns miss.
- Environment: a uv-managed Python that is killed at startup on this machine; a registry unreachable from the container VM (solved with Apple `container`).

### Future work

- Ossie export (plan Task 15) with the `apache-ossie` git dependency, and validation against the Ossie schemas.
- Apply approved enrichments: add joins to the graph, descriptions to the entities, metrics to the tools; re-embed.
- Evaluate an agent that writes SQL with the tools against the golden queries (the design's 80% target); an MCP server around the tools.
- Cluster validation transport for `validate_flink_sql` (confluent-sql, REST or a SQL gateway); dialect support for `MATCH_RECOGNIZE`.
- Multi-schema support and pgvector index tuning; column context ("`tenant_id` of `orders`") in embedded text; dbt tests and seeds as sources of keys.

## Task 15: Ossie export

- `ontology/ossie_export.py` maps the ontology onto the `apache-ossie` models (dependency pinned to commit 344259a, direct git reference, hatch `allow-direct-references`): tables with columns -> `OssieDataset` (source = topic, primary key, description), columns -> `OssieField` (expression = column, Flink type mapped to Ossie logical types, event-time column = time dimension), `joins_to` -> `OssieRelationship`, streaming semantics -> a `STREAMHOUSE` `nonportable_extensions` entry (topic, changelog mode, event time, watermark; join type and temporal flag on relationships). Approved enrichments: synonyms -> `ai_context`, approved descriptions replace the current ones, metrics -> dataset metrics, joins -> relationships. Sink tables without columns are skipped; duplicate names get a suffix; no table with columns raises `ValueError`.
- Validity is checked by constructing Ossie's own models and by a YAML and JSON round trip through `OssieDocument.from_ossie_yaml/json`; the ontology-layer JSON schema (`ontology/ontology.json`) and the semantic-model JSON schema were not run.
- `streamhouse-export` (`--format yaml|json`, `--name`, `-o`, `--db-url`) reads the stored ontology and approved enrichments; checked end to end on the sample ontology: 8 datasets, 7 relationships, loads back.

## QueryAssistant demo: Task 1, snapshot runner (2026-11-20)

Spike against the deployed c360 environment with confluent-sql 0.9.0 (`confluent_sql.connect`, flink API key, snapshot compute pool):

- A plain `cursor().execute("SELECT ...")` runs in `ExecutionMode.SNAPSHOT`; the driver sets `sql.snapshot.mode=now` itself. A COUNT over `dim_customers` took about 7 s.
- Bad SQL does not raise ProgrammingError: the cluster rejects it as `OperationalError("... submission failed: SQL validation failed ... Caused by: Column 'x' not found")`. The runner classifies on the message so SQL mistakes (charged to the arm) and infrastructure failures (excluded from the scores) stay apart.
- `SHOW CREATE TABLE` works for `src_*` and `cdc.public.*` (backtick the dotted name) but fails for `dim_transactions` ("not a regular table"); `DESCRIBE` works, so `table_ddl` falls back to it.
- Schema traps visible in the real DDL: `src_transactions.customer_id` is STRING and `amount` is DECIMAL(10, 0) (cents lost) while the raw `cdc.public.transactions.amount` is DECIMAL(18, 2); `dim_customers` holds only 10 customers.

## QueryAssistant demo: Task 4, the c360 ontology (2026-11-20)

Built into its own database with `query-assistant-demo/scripts/build_c360_ontology.sh` (dbt project + DDL of the raw CDC tables + Schema Registry value subjects). Result: 272 entities, 23 table concepts, no Kafka Connect or chat tables.

What the existing extractors did on a real project:
- dbt alone is thin: no column types, no descriptions, the raw `cdc.transactions` source has no columns.
- Fixed in the parent extractor: a `{{ config(... pre_hook=["... {{ source() }} ..."]) }}` block was cut at the first `}}`, leaving SQL garbage and dropping lineage for src_transactions, src_cards and src_customers. `_strip_config` now counts parentheses outside strings (test added in `tests/test_extractors.py`).
- Still unparsed: the three CEP models (fct_fraud_probe, fct_smb_spike, fct_merchant_streak) use MATCH_RECOGNIZE, the known dialect gap. They stay in the ontology with columns but without lineage.
- Registry subjects add types to the dbt models (dim_transactions.amount DECIMAL(10, 0), transacted_at TIMESTAMP_LTZ(6)). The Debezium envelope subjects `cdc.public.*` only add noise concepts (Envelope, Value, Source, block) and no flat columns, so they are left out; the hand-written DDL in `flink_sqls/` provides the raw tables (amount DECIMAL(18, 2), plus the `__table/__timestamp/__operation` envelope columns).
- Registry schemas named just `Record` (company_profile, consent_drop_reason, enroll_drop_reason) become a concept called "Record"; left out of the demo, extractor naming not changed.
- No `joins_to` between customers and transactions: the dbt SQL never joins them. Only fct_c360_profile has one. `find_join_path("dim_customers", "dim_transactions")` answers not found. The JoinsAgent could suggest it, but approving an enrichment does not yet change the ontology (known limitation), so the demo ontology has no customer-to-transaction join. The hero question needs only dim_transactions.
- The c360 `.env` must be exported before live runs: a Confluent variable already set in the shell (another environment, another registry) wins over the file because dotenv does not override. The build script sources the file itself.

## Confluent Cloud default watermark (2026-11-20)

A table that declares no WATERMARK still has event time on Confluent Cloud: the system column `$rowtime` with the default `SOURCE_WATERMARK()` strategy (lateness under 5 s). The ontology left `event_time_column` and `watermark_strategy` empty for such tables (`flink_metadata` table; the c360 sources declare none, so all 23 tables were empty), which also made every table look unsafe for temporal joins.

`OntologyBuilder.merge(confluent_cloud_defaults=True)` and `streamhouse-build --confluent-cloud-defaults` now fill those two fields for every table without a declared watermark (declared ones are kept, as are primary key, changelog mode and topic). It is opt-in so the sample ontologies and golden queries keep their no-event-time cases; the c360 build script turns it on. `get_table_ddl` declares the `$rowtime` metadata column when the event time is `$rowtime` and no such column is listed. `SHOW CREATE TABLE` on the cluster does not print the implicit watermark, so the ontology is the only place it is written down. Not done: reading a watermark from dbt schema/config (the extractor does not look for one; c360 has none).

Follow-up, same day: the dbt extractor now reads streaming semantics instead of leaving them to the defaults. `DbtExtractor.extract_metadata()` returns, per model, the `changelog.mode` found in the `with` option of its `config()` (a regex over the balanced config block, so a `pre_hook` string with its own `'changelog.mode' = 'append'` does not count) and the watermark found in a model-level `constraints: - type: custom, expression: "WATERMARK FOR col AS expr"` of its YAML (the syntax used in flink-studies/e2e-demos/dr-car-rides). `OntologyBuilder.merge(dbt_metadata=...)` combines it with the Flink DDL metadata (changelog mode from the DDL `WITH`, `WATERMARK FOR` clause, both already extracted): dbt wins field by field, `append` being the default a non-default mode from either side wins, and the Confluent Cloud default fills only what is still undeclared. In c360 this turned 11 tables from the wrong `append` into `upsert` (src_cards, src_customers, dim_customers, dim_account_tx_agg, dim_tx_x_account, fct_c360_profile and the fct_crm_* models). No c360 model declares a watermark, so all keep `$rowtime` / `SOURCE_WATERMARK()`.

Second follow-up: the dbt extractor also reads the primary key and the topic. Primary key: `type: primary_key` constraints on the model's columns in the YAML (in column order for a composite key) or a model-level `primary_key` constraint with `columns`. Topic: dbt makes the topic the model's name, i.e. its file name (`dim_customers` is also the topic `dim_customers`); a source table's topic is its `identifier` (`cdc.public.transactions` for the `transactions` source), else its name. Every model and source table now has a metadata entry, and dbt wins over the Flink DDL for these fields. In c360 this gives 17 tables a primary key (so `describe_concept` marks them temporal-join safe), and the fraud CEP models, the raw CDC tables and the two code tables keep none because none is declared. Tables known only from the registry (country_codes_value, currency_codes_value) get theirs from the subject, see below.

Not read from dbt: column `data_type`s of the YAML, and watermarks in other spellings (a column-definition list at the top of a model's SQL, as in flink-studies' customers_faker.sql). A Flink DDL that names a different `topic` than the dbt model's name for the same table loses to the dbt value (dbt first); not met in c360.

Third follow-up: for a table that comes from the Schema Registry the topic is the subject without its suffix, the Confluent Cloud naming convention (`cdc.public.accounts-value` -> `cdc.public.accounts`; only a trailing `-value` or `-key` is removed, a subject that follows neither gets no topic, nested records and fields get none). `OntologyBuilder` derives it from the registry entities; dbt, then Flink, then the registry is the priority order for the topic, and the registry topic also fills a dbt table that declares none. In c360 all 23 tables now have a topic.

## QueryAssistant demo: Task 5, the assistant (2026-11-20)

`QueryAssistant` (Agno agent, one per arm) answers with one SELECT, runs it through the snapshot runner and feeds a failing statement and its error back, up to 2 retries, the same in every arm. The shared instructions say Flink SQL on Confluent Cloud, one SELECT in a sql fence, table name = topic name, backticks for dotted names. The none arm adds nothing, the ddl arm the CREATE TABLE text of the domain tables (`cluster_tables(ontology)`: their topic names, since `transactions` is `cdc.public.transactions` on the cluster), the ontology arm the six agent tools and a line telling it to look up tables and validate before answering.

First live run, hero question for one real customer, one attempt per arm, 9B model (a smoke test, not a measurement):
- none: guessed `transactions`, then `` `cdc.j9r-jtbd1-kafka.transactions` ``; three attempts, all rejected by the cluster (table does not exist).
- ddl: found `dim_transactions` but invented functions (`DATEDIFF`, `GENERATE_DATE_ARRAY`, `MIN()` in a cross join); three attempts, none ran.
- ontology: found `dim_transactions` and used its `transaction_month` column, but wrote PostgreSQL casts (`::DECIMAL`), which Flink rejects at the first colon; three attempts.
The 9B model's Flink SQL is the limit in every arm, so a clear win for the ontology arm is not a given; Task 7 measures it over several runs and cases.

Operational findings: the `LLM_URL` of the project `.env` points at 169.254.130.184 (link-local, not the oMLX server at 10.0.0.149:7999), pass `LLM_URL` explicitly; the first token of a trivial prompt took 20 s on a cold model; the driver's default 10 s HTTP timeout made `SHOW CREATE TABLE` time out now and then, `connect_from_env` now allows 45 s with a 120 s results window (the driver warns when the window is not longer than one HTTP timeout); fetching 23 table definitions one by one takes about a minute, so the ddl text should be fetched once per run.

## QueryAssistant demo: Task 6, runner, report and CLI (2026-11-20)

`query-assistant run --cases cases.jsonl --arms none,ddl,ontology --k 3 --env-file <c360 .env> -o report.md` runs every case through every arm k times, scores each final query (parses, ontology, executes, matches) and writes a Markdown report with counts per arm and layer, and for each case the first failing layer, error and SQL per arm. `query-assistant ask "<question>" --arm ontology --execute` answers one question. The reference SQL runs once per case; a case whose reference is empty or fails is skipped and listed in the report.

Decisions worth remembering:
- `--env-file` sets only Confluent variables (FLINK_, CLOUD_, CONFLUENT_, SCHEMA_REGISTRY_, ENVIRONMENT_ID) and replaces what the shell holds. The c360 `.env` also has LLM_MODEL and LLM_API_KEY for its own app; loading those would silently switch the model.
- An outage or a failed model call (timeout) is an infrastructure error: shown separately, not counted in the rates. A malformed tool call is different: the oMLX server replies "Model output contains an unrecoverable tool call" when the 9B model garbles one. That is the arm failing, so it is a failed attempt (retried, fed back) and, if every attempt ends that way, a run without SQL that fails the parse layer.
- The DDL of the domain tables is fetched once per run, before the first question.

Live check of `ask`, ontology arm, "How many customers are there?": the model used the raw `cdc.public.customers` table with an invented `WHERE op = 'c'`; the query ran and returned 0 (dim_customers holds 10). A run that executes but answers wrongly is exactly what the `matches` layer is for.

## QueryAssistant demo: Task 7, cases and first comparison (2026-11-20)

12 cases (`query-assistant-demo/cases.jsonl`), 3 arms, 3 runs each, 108 runs in about 30 minutes against Confluent Cloud with the 9B model. Matches (result equals the reference): none 5/36 (14%), ddl 24/35 (69%), ontology 22/35 (63%); one run each of ddl and ontology was an infrastructure error. The hero question ("average number of transactions per month for customer X", answer 14.0) was answered by no arm.

The hypothesis is not confirmed by this run: context is worth a lot (14% to about two thirds), but the ontology arm did not beat plain DDL (22 against 24 of 35, noise at this sample size). It won two questions and lost three, and the visible cause is a bug in the ontology tools for Confluent Cloud naming: the ontology calls the raw CDC tables `transactions` and `customers`, the cluster calls them `cdc.public.transactions` and `cdc.public.customers`. `get_table_ddl` writes `CREATE TABLE transactions` with the topic only in a comment, `describe_concept` lists the topic among many fields, and `validate_flink_sql` flags the right name as unknown and accepts the wrong one, so the ontology steers the agent toward a name the cluster rejects. The ddl arm gets the cluster's own names. Candidate fix: expose the cluster table name (the topic) as `table_name` in `describe_concept`, in the generated DDL and in the validator, then rerun.

Other limits, all listed in the README: one 9B model, 12 questions written by me, 211 rows and 10 customers (no cancelled transactions, so no trap for them), an ontology without descriptions, synonyms, metrics or join paths (approved enrichments are not applied), and a DDL arm that has exact types from the cluster.

## QueryAssistant demo: table names, layers and the second comparison (2026-11-20)

Fix of the ontology tools after run 1 (user-approved, with the instruction that curated dimensions and facts should weigh more than raw data): `FlinkMetadata.table_name` (name on the cluster: dbt source `identifier`, registry-only tables named like their topic under `--confluent-cloud-defaults`), `ontology/layers.py` (gold `dim_`/`fct_`/`fact_`, silver `src_`/`stg_`, bronze dbt sources, unknown), term resolution in `describe_concept` and `get_table_ddl` (a term goes to the most curated table with the same base name; an exact cluster name is honoured, with `preferred` pointing at the better table), cluster names in DDL, join paths, lineage and search hits, a layer boost in `search_semantic`, and a validator that knows cluster names, rejects the ontology's name for a renamed table and warns when a raw or staging table is used while a gold one exists.

Run 2 (same 12 cases, model and settings, 108 runs, about 30 minutes): matches none 5/36 (14%), ddl 21/34 (62%), ontology 35/36 (97%); run 1 was 14%, 69%, 63%. The unchanged arms act as a control: none identical, ddl moved by 3 right answers, single questions swing between 3/3 and 0/3, so a few runs mean nothing, but the ontology arm's gain (22 to 35) is far larger and came from 5 questions improving, none worse. The hero question went from 0/3 to 3/3 in the ontology arm; the query (`COUNT(*) / COUNT(DISTINCT transaction_month)` on `dim_transactions`) matches the reference here but is fragile (integer division, month-of-year column). The one miss, `top_merchant_category`, returned the right category plus an extra count column, which the strict row comparison rejects.

Main caveat: the fixes came from reading run 1's failures on these same 12 questions. They are general, but confirming them needs questions written afterwards. Also open: a ddl arm that knows the layers, a stronger model, richer data, enrichment applied to the ontology, an explicit layer setting for projects that do not use the dim_/fct_/src_ prefixes.

## Route B: Claude Code with the skill (2026-11-20)

Built: `streamhouse-tools` (parent project, `cli/tools.py`: concepts, describe, join-path, ddl, search, validate, JSON output, database from `--db-url`, `$ONTOLOGY_DB_URL` or `$DATABASE_URL`, no .env file read), `skills/flink-sql-with-ontology/SKILL.md`, `ClaudeAssistant` (subclass of QueryAssistant that calls `claude -p --output-format stream-json`, resumes the session on retries) and `query-assistant run-claude`. Isolation of the experiment: empty temp directory per arm, `--setting-sources project` (no user skills or CLAUDE.md settings), `--tools ""` plus `--disable-slash-commands` for none/ddl, `--tools Bash,Skill` with `--allowedTools "Bash(streamhouse-tools:*)" Skill` for ontology, an environment holding only login and proxy variables, PATH, and `ONTOLOGY_DB_URL`. `--bare` was not used: it skips keychain reads and would break a subscription login. The init event of each probe showed 0 tools and 0 skills in the baseline and the one skill in the ontology arm (Claude Code's own bundled skills are always listed).

Smoke test (hero question, a count, a join; 1 run per arm; sonnet): the skill triggered by its description in 3 of 3 calls, 13 tool calls, 3 of 3 right answers in the ontology arm; ddl 2 of 3; none 0 of 1 (the other two runs were misfiled, see below).

Bug found on the way and fixed: the baseline Claude, told its table does not exist, probes `INFORMATION_SCHEMA`, which the cluster refuses ("Access to INFORMATION_SCHEMA is currently limited"). The runner classified any refusal without a known phrase as an infrastructure error and dropped the run. Now a refused statement is the SQL's fault unless it reads like authentication, capacity or a network problem. The four infrastructure errors of the earlier rounds may include such cases; their messages were not kept (README has the sensitivity: conclusions unchanged).

Superseded by the next section: the full held-out run is done; the 12 main questions on Claude and a comparison across models are not.

## Held-out run with Claude, and dbt extractor fixes (2026-11-23)

Held-out set (9 questions, 3 needing joins), sonnet, 1 run per arm, three arms, about $0.87 in all: matches none 0/7, ddl 6/9 (67%), ontology 8/8 (100%); the skill triggered in 9 of 9 ontology calls (42 tool calls). Three runs (1 ontology, 2 none) were infrastructure errors with no message kept; counted as failures the ontology arm is 8/9 and none 0/9, the ordering is the same. The ontology validator flagged two correct joins as unknown: the ontology has no join paths because the c360 dbt project declares no relationships. The first launch failed instantly (PostgreSQL container stopped); `scripts/start_postgresql.sh` restarted it and the `c360_ontology` data was intact. Reading: consistent with run 2 on questions written afterwards, but one run per arm and one model, so not conclusive. Details in `query-assistant-demo/README.md`.

While rebuilding the c360 ontology, two extractor problems appeared and were fixed (commits 2c0b2bf, b4a6107):

- dbt YAML with an unquoted colon in a description (`description: Generational cohort: Gen Z, ...`, single or multi line) is invalid YAML, and the extractor skipped the whole file, so every model in `dim_transactions.yml`, `fct_c360_profile.yml` and `dim_customers.yml` lost its descriptions. `DbtExtractor` now retries after quoting such plain descriptions, and parses each file once (warnings were repeated two or three times). The three files in streamhouse_c360_demo were also converted to `>-` blocks, since dbt rejects them too (uncommitted in that repo).
- `MATCH_RECOGNIZE` models (`fct_smb_spike`, `fct_fraud_probe`, `fct_merchant_streak`) did not parse: the Spark-based vendored Flink dialect has no MATCH_RECOGNIZE keyword (it was read as a table alias), and sqlglot has no rule for Flink's `WITHIN INTERVAL ...` after PATTERN. The keyword was added to `FlinkTokenizer` and `strip_confluent_clauses` now removes the WITHIN bound (also applied inside `analyze_sql`). The c360 project extracts with no warnings: 249 entities, 254 relationships. Process table functions with `PARTITION BY` remain a known parser gap.

The ontology database `c360_ontology` predates these fixes, so it has no descriptions for those models. The comparison numbers above were measured without them; rebuilding with `scripts/build_c360_ontology.sh` makes a different experiment.

Not done yet: a full Claude run on the 12 main questions (about $2 with sonnet), more than one run per arm, a comparison across models, join paths in the ontology.


## streamhouse-extract merged into streamhouse-build (2026-11-27)

The three extractors were run by two CLIs: `streamhouse-build` (extract, merge, store) and `streamhouse-extract` (one extractor, print). Two code paths for the same calls had already drifted: `extract dbt` never called `extract_metadata()`, so it hid the topic, primary key, changelog mode and watermark that the build used. Decision (user: always reuse, never duplicate logic): remove `streamhouse-extract`. `streamhouse-build` gained `--json` (merged ontology plus `flink_metadata` on stdout, summary on stderr) and `-o FILE`, reusing `flink_to_json`; `--dry-run` covers the no-database use. Removed `cli/extract.py`, `tests/test_cli_extract.py`, the script entry and the helpers only it used (`to_json`, `summary`, `flink_summary`, `emit`, `emit_text`). The extract tests that guarded behaviour build did not test (bad dbt path, no .sql files, registry credentials from environment and env file, several subjects, unknown subject) moved to `tests/test_cli_build.py`. Earlier sections above describe the old command and stay as history. One loss: the per-table `topic= pk= event_time=` summary lines; they are in the JSON.

## Embeddings served by oMLX, no local model (2026-11-27)

The embedding model is no longer loaded in the process. Loading sentence-transformers cost seconds of torch import and printed two warnings (torch's macOS "Redirects are currently not supported" notice and the Hugging Face "unauthenticated requests" warning); a first fix (try the local cache first, silence torch's logger) was dropped in favour of this. `EmbeddingPipeline` now calls an OpenAI-compatible `/embeddings` endpoint (`OpenAIEncoder`, batches of 64, order restored by `index`): `EMBEDDING_URL`, `EMBEDDING_MODEL`, optional `EMBEDDING_API_KEY`. Decision (user): no fallback to sentence-transformers and no coexistence of two models while the solution is under heavy development; with `EMBEDDING_URL` unset the command stops with a message naming the variable. `streamhouse-build` checks this before extracting or storing anything (`--no-embeddings` and `--dry-run` do not need it); `streamhouse-tools search` fails cleanly; the demo's `ask`/`run` do too, and the Claude ontology arm passes `EMBEDDING_*` to its subprocess so the skill's `search` works. `sentence-transformers` (and with it torch and transformers) is out of the dependencies.

Checked against the local oMLX server (`http://localhost:7999/v1`): `bge-small-en-v1.5-8bit` returns 384-dimension unit vectors, which fit `vector(384)`; `nomicai-modernbert-embed-base-4bit` returns 768 and would need a schema change. The live embedding tests (including the search-quality one) pass with bge. The `c360_ontology` database was dropped, since its 272 vectors came from all-MiniLM-L6-v2 and the vectors of two models cannot be compared; rebuild with `scripts/build_c360_ontology.sh` with `EMBEDDING_URL` and `EMBEDDING_MODEL` set. Stored vectors do not record their model, so a later model change needs the same drop and rebuild. The USAGE search spot-checks were measured with MiniLM and have not been rerun. The comparison results (runs 1 and 2, the held-out run) used MiniLM-embedded search in the ontology arm; a rebuilt ontology changes that part of the experiment.

## Local `.env` (2026-11-27)

A git-ignored `.env` at the repository root holds the local settings (ONTOLOGY_DB_URL, EMBEDDING_*, LLM_*); `.env.example` is the tracked template and a test keeps its keys in step with what the code reads. The CLIs find the file from the working directory upward (python-dotenv, no override), so the demo run from `query-assistant-demo/` finds it too. Confluent Cloud settings are not in it: they are loaded into the shell from the c360 project (`set -a; source .../apps/backend/.env; set +a`). Problem found while doing this: that c360 file defines `DATABASE_URL` (its application database, localhost:5432/c360db) and, because dotenv never overrides a variable that is already set, sourcing it first would have made `streamhouse-build` target the c360 application database. The database URL rule is now one function, `db_url_from_env` (`--db-url`, then `ONTOLOGY_DB_URL`, then `DATABASE_URL`), used by build, enrich, validate, export and tools; the ontology tools no longer have their own copy of the rule. `LLM_MODEL` and `LLM_API_KEY` also exist in the c360 file (same values today); if they diverge, the sourced ones win over `.env`. A first version of the new tests leaked `DATABASE_URL` values into later tests (dotenv writes into `os.environ` for good); the fixture now registers the variables with monkeypatch so they are removed after the test.
