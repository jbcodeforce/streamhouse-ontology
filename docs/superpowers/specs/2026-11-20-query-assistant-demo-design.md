# QueryAssistant demo: does the ontology make an agent write better Flink SQL?

Status: draft for approval, 2026-11-20.

## Intent

Show, with measurements, that an LLM agent turns a plain-English business question into a better Flink SQL query when it can use the ontology than when it cannot. The headline case: "what is the average number of transactions per month for customer X". The comparison runs on the streamhouse_c360_demo pipeline already deployed on Confluent Cloud, so "better" means: the query runs as a snapshot query and returns the same answer as a reference query.

This closes the gap noted in `notes.md`: the design's 80% target for agent-written SQL was never measured, because the golden queries are reference SQL, not agent output.

## Goals

- A `QueryAssistant` (Agno agent) that answers a question with one Flink SQL SELECT.
- Three arms, same model, same prompt wording, same retry budget:
  - none: the question only.
  - ddl: the question plus raw `SHOW CREATE TABLE` output for every table.
  - ontology: the question plus `AgentTools` (list_concepts, describe_concept, find_join_path, search_semantic, get_table_ddl, validate_flink_sql).
- A JSONL file of English questions, each with a reference SQL, built on the c360 tables.
- A runner that scores every generated query in layers and prints a per-arm comparison table.
- Snapshot execution through the `confluent-sql` driver (PyPI, 0.9.0, DB-API).

## Non-goals and anti-goals

- Not a production assistant, no UI, no streaming queries, no INSERT/DDL.
- Not a model benchmark. One local model (Ornith-1.5-9B on oMLX), results are about the arms, not the model.
- Failure of the demo: a gap that exists only because the ontology was tuned to the questions, or because the baseline was starved of the schema. Mitigations: the ontology is built from the c360 dbt project and Flink SQL files only, never from the question file; the ddl arm exists so schema access alone is not credited to the ontology.

## Constraints

- Lives in `streamhouse-ontology/query-assistant-demo/` with its own `pyproject.toml` (uv, hatchling, pytest, `tests/`), depending on the parent package by path. Python 3.11.
- Confluent Cloud settings come from `../streamhouse_c360_demo/apps/backend/.env` (loaded by `set -a; source; set +a` or `--env-file`). Variables used: FLINK_API_KEY/SECRET, FLINK_ENV_ID, FLINK_ORG_ID, FLINK_SNAPSHOT_COMPUTE_POOL_ID, CLOUD_PROVIDER, CLOUD_REGION, FLINK_DATABASE. Secrets are never printed, logged or committed.
- Only a single SELECT is ever sent to the cluster; anything else is rejected before sending. Every statement has a timeout.
- The ontology is stored in its own database (`c360_ontology`) on the existing pgvector container (`scripts/start_postgresql.sh`), built with `streamhouse-build` from `../streamhouse_c360_demo/pipelines` (dbt),  and Schema Registry when reachable.
- LLM endpoint from `LLM_URL` / `LLM_MODEL` / `LLM_API_KEY` as in the parent project.
- TDD, per the repo AGENTS.md: unit tests first, fakes for the LLM and for the cluster; live runs are opt-in (`RUN_LIVE=1`).

## Approaches considered

1. Layered scoring (chosen): parse, ontology checks, executes as snapshot, result equals reference. Strongest semantic check; needs the deployed data, which exists.
2. Structure checks only (expected tables and filters): no cluster needed, but a query can pass and return wrong numbers.
3. LLM judge: noisy when the judge is a 9B model; rejected as the headline metric.

## Design

Cases (`cases.jsonl`, one object per line): `id`, `question`, `tags`, `params` (for example a customer id taken from live data), `reference_sql`, `expect_tables`, `compare` (`scalar` with tolerance, or `rows` order-insensitive). The reference SQL is never shown to any arm.

Scoring layers, each reported separately and cumulatively:
1. parses (sqlglot Flink dialect);
2. ontology checks pass (the parent `validate_flink_sql`, offline);
3. executes as a snapshot query within the timeout, no error;
4. result equals the reference result.
The headline figures are layers 3 and 4. Layer 2 uses the ontology's own validator, so it is shown but not counted as evidence of quality.

Run protocol: each case, each arm, K runs (default 3), because the model is non-deterministic. Retry budget: up to 2 retries, feeding back the cluster error text, identical in all arms. The report lists per-arm pass rate per layer and, per case, the generated SQL and the first failing layer, so the reader can see why the baseline failed (for example querying `cdc.public.transactions`, counting CANCELLED rows, or grouping on a string timestamp).

Hero case, my definition (to confirm): the average, over the calendar months in which the customer has at least one transaction, of the number of non-cancelled transactions in the month, for a given `customer_id`. Reference SQL uses `src_transactions` or `dim_transactions`. Months with zero transactions are not counted.

Components: `query_assistant.py` (agent, arm selection), `snapshot.py` (confluent-sql wrapper: connect from env, SELECT-only guard, timeout, fetch rows), `cases.py` (loader and validation), `scoring.py` (layers, result comparison), `run_demo.py` console script, `README.md` with results.

## Risks the builder should check early

- Snapshot mode with confluent-sql: confirm how to request a snapshot query on the snapshot compute pool and that results come back through the cursor. A first read-only connection test already succeeded (SHOW TABLES lists the c360 tables, including dotted names such as `cdc.public.transactions`).
- Do the parent extractors handle backticked dotted table names such as `cdc.public.transactions` and dbt `source()` references? Unverified.
- A 9B model may call tools badly. If so the ontology arm falls back to injecting `describe_concept` output for tables found by `search_semantic`; record whichever is used.
- Small sample size: with about 10 to 15 cases and K=3 the report must show counts, not just percentages.

## Left to the builder

Case list beyond the hero case (aim for 10 to 15 covering single-table aggregates, joins customers to transactions, time windows, a trap per table family), prompt wording, report format, the choice of the customer id used in `params`.
