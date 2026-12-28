# QueryAssistant demo Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Measure whether an Agno agent writes better Flink SQL from plain English when it can use the ontology, scored against live Confluent Cloud snapshot queries on the c360 pipeline.

**Architecture:** A new uv project `query-assistant-demo/` (package `query_assistant`) depends on the parent `streamhouse_ontology` by path. `QueryAssistant` runs in three arms (none, ddl, ontology) with an identical retry loop; `scoring` grades each final query in four layers; `run` repeats every case K times per arm and prints a comparison.

**Tech Stack:** Python 3.11, uv, hatchling, pytest + pytest-mock, typer, agno (OpenAILike), `confluent-sql` 0.9.0 (DB-API, `confluent_sql.connect`), sqlglot Flink dialect and `AgentTools` from the parent package, PostgreSQL + pgvector container.

**Spec:** `docs/superpowers/specs/2026-11-20-query-assistant-demo-design.md`

## Global Constraints

- Lives in `streamhouse-ontology/query-assistant-demo/`: `src/query_assistant/`, `tests/`, `pyproject.toml` (hatchling, pytest `testpaths = ["tests"]`), run with `uv run` from that folder. Python >=3.11.
- Cloud settings from `../streamhouse_c360_demo/apps/backend/.env`: FLINK_API_KEY, FLINK_API_SECRET, FLINK_ENV_ID, FLINK_ORG_ID, FLINK_SNAPSHOT_COMPUTE_POOL_ID, CLOUD_PROVIDER, CLOUD_REGION, FLINK_DATABASE. Secrets never printed, logged, committed or put in test output.
- Only one SELECT is ever sent to the cluster, with a timeout; everything else is rejected before sending.
- Ontology in its own database `c360_ontology` on the container from `scripts/start_postgresql.sh` (localhost:5433, user/password `ontology`), built from `../streamhouse_c360_demo/pipelines` (dbt) and Schema Registry when reachable; never from the cases file.
- LLM from `LLM_URL`, `LLM_MODEL`, `LLM_API_KEY` (parent `config_from_env`, `make_llm`); model `Ornith-1.5-9B-MLX-8bit`.
- Unit tests use fakes for the LLM and the cluster; live tests need `RUN_LIVE=1`.
- TDD. Comment each function with its intent. Markdown without heavy bold.
- Git: no commit until the user asks (user rule). Each task ends at a review checkpoint where the changes are left staged-ready; Conventional Commits when asked.

## Review Focus

- Model answers with no SQL, several statements, a trailing `;` or a non-SELECT: scored as failed at the right layer, never crash the run, nothing but one SELECT reaches the cluster (Task 1, 3, 5).
- Cluster unreachable, timeout or auth error: recorded as `infra_error`, excluded from pass rates and reported separately, so an outage is not charged to an arm (Task 3, 6).
- Reference query returns no rows (customer id missing): the run aborts for that case with a clear message; empty must not "match" empty (Task 3).
- Equivalent results that differ in column names, row order, Decimal vs float, or int vs float: still match (Task 3).
- Secrets absent from errors, reports and logs even when the driver echoes the request (Task 1, 6).

---

### Task 1: Project scaffold and snapshot runner

**Files:**
- Create: `query-assistant-demo/pyproject.toml`, `src/query_assistant/__init__.py`, `src/query_assistant/snapshot.py`, `tests/test_snapshot.py`, `tests/test_snapshot_live.py`
- Modify: `notes.md` (record the snapshot findings)

**Interfaces:**
- Produces: `class SnapshotError(RuntimeError)`, `class UnsafeSqlError(SnapshotError)`, `class InfraError(SnapshotError)`; `ensure_single_select(sql: str) -> str` (stripped, no trailing `;`); `@dataclass SnapshotResult(columns: list[str], rows: list[tuple])`; `class SnapshotRunner(connect: Callable[[], Connection], timeout_s: float = 120)` with `run(sql: str) -> SnapshotResult` and `table_ddl(name: str) -> str`; `connect_from_env(environ: Mapping[str, str] | None = None) -> Connection`.

- [ ] **Step 1:** `pyproject.toml`: deps `confluent-sql>=0.9`, `typer`, `agno`, `openai`; `[tool.uv.sources] streamhouse-ontology = { path = "..", editable = true }`; dev extra pytest, pytest-mock; scripts added in Task 6.
- [ ] **Step 2: Write failing tests** in `tests/test_snapshot.py`: `test_ensure_single_select_accepts_select_and_with` (SELECT and WITH...SELECT pass, trailing `;` stripped), `test_rejects_insert_ddl_and_multiple_statements` (INSERT, CREATE TABLE, DROP, `SELECT 1; SELECT 2` raise `UnsafeSqlError`; a `;` inside a string literal is fine), `test_run_returns_columns_and_rows_from_cursor` (fake connection/cursor), `test_run_never_sends_unsafe_sql` (fake connection records zero execute calls), `test_driver_failure_becomes_infra_error` (connection raising `httpx.ConnectError` and a timeout), `test_error_text_has_no_secret` (fake raising an error containing the API secret value; `str(exc)` does not contain it).
- [ ] **Step 3:** Run `uv run pytest tests/test_snapshot.py -v`. Expected: FAIL, module missing.
- [ ] **Step 4:** Implement `snapshot.py`. Parse with the parent `split_statements`/sqlglot Flink dialect for the guard; redact any env secret values from messages; map driver and httpx errors to `InfraError`, SQL errors reported by the cluster to `SnapshotError`.
- [ ] **Step 5:** Spike (live, opt-in): write `tests/test_snapshot_live.py::test_snapshot_returns_rows` (skipped without `RUN_LIVE=1`) running `SELECT COUNT(*) FROM dim_customers` through `connect_from_env()`. Find from the confluent-sql README and driver how to request snapshot mode on the snapshot pool (expected: `SET 'sql.snapshot.mode' = 'now'` or a connection/cursor option) and make `SnapshotRunner` apply it. Run `set -a; source ../../streamhouse_c360_demo/apps/backend/.env; set +a; RUN_LIVE=1 uv run pytest tests/test_snapshot_live.py -v`. Expected: PASS with a row count above 0. Record the mechanism and latency in `notes.md`.
- [ ] **Step 6:** Run `uv run pytest -v`. Expected: all pass, live test skipped. Review checkpoint.

### Task 2: Cases file and loader

**Files:**
- Create: `src/query_assistant/cases.py`, `tests/test_cases.py`, `tests/fixtures/cases_ok.jsonl`

**Interfaces:**
- Produces: `@dataclass(frozen=True) Case(id: str, question: str, tags: list[str], params: dict[str, str | int], reference_sql: str, expect_tables: list[str], compare: Literal["scalar", "rows"], tolerance: float = 0.01)`; `load_cases(path: Path) -> list[Case]`; `class CasesFileError(ValueError)` naming file, line and field.

- [ ] **Step 1: Write failing tests:** `test_load_cases_reads_jsonl` (two cases), `test_params_are_substituted_in_question_and_reference` (`{customer_id}` in both becomes the param value), `test_missing_field_names_line_and_field`, `test_duplicate_ids_rejected`, `test_unknown_compare_rejected`, `test_unresolved_placeholder_rejected`, `test_blank_lines_and_comment_lines_ignored` (lines starting `#`).
- [ ] **Step 2:** Run `uv run pytest tests/test_cases.py -v`. Expected: FAIL.
- [ ] **Step 3:** Implement `cases.py` with plain `json` and `str.format_map`-style substitution that raises on missing keys.
- [ ] **Step 4:** Run the file, then `uv run pytest -v`. Expected: pass. Review checkpoint.

### Task 3: Scoring layers and result comparison

**Files:**
- Create: `src/query_assistant/scoring.py`, `tests/test_scoring.py`

**Interfaces:**
- Consumes: `SnapshotResult`, `SnapshotRunner`, `InfraError`, `SnapshotError` (Task 1); `Case` (Task 2); parent `validate_flink_sql(sql, ontology) -> dict` with keys `errors`, `warnings`; `Ontology`.
- Produces: `LAYERS = ("parses", "ontology", "executes", "matches")`; `results_match(actual, expected, compare, tolerance) -> bool`; `reference_result(case, runner) -> SnapshotResult` (raises `EmptyReferenceError` when no rows); `@dataclass ScoredRun(case_id, arm, run, sql, passed: dict[str, bool], first_failure: str | None, error: str | None, infra_error: bool)`; `score_sql(sql: str | None, case, arm: str, run: int, ontology, runner, expected: SnapshotResult) -> ScoredRun`.

- [ ] **Step 1: Write failing tests** (fake runner): `test_results_match_scalar_within_tolerance` (4.0 vs 4.004 true, 4.0 vs 4.5 false), `test_results_match_ignores_row_order_and_column_names` (compare="rows"), `test_decimal_float_and_int_compare_equal`, `test_empty_reference_raises`, `test_empty_actual_never_matches_nonempty`, `test_none_sql_fails_at_parses`, `test_parse_error_stops_layers` (later layers False, `first_failure == "parses"`), `test_ontology_failure_still_runs_execution` (layers are independent for reporting, `first_failure == "ontology"`), `test_cluster_error_fails_executes_and_keeps_message`, `test_infra_error_flagged_and_not_a_layer_failure`, `test_unsafe_sql_fails_executes_without_sending`.
- [ ] **Step 2:** Run `uv run pytest tests/test_scoring.py -v`. Expected: FAIL.
- [ ] **Step 3:** Implement `scoring.py`: normalise values (Decimal/int/float to float, strings stripped, timestamps to ISO strings), compare rows as sorted multisets after normalisation; `matches` only evaluated when `executes` is true.
- [ ] **Step 4:** Run `uv run pytest -v`. Expected: pass. Review checkpoint.

### Task 4: c360 ontology in its own database

**Files:**
- Create: `query-assistant-demo/scripts/build_c360_ontology.sh`, `tests/test_c360_ontology_live.py`
- Modify (only if the test shows a gap): the parent extractor under `src/streamhouse_ontology/extractors/` with a new test in the parent `tests/`; `notes.md`

**Interfaces:**
- Produces: database `c360_ontology` populated; `open_ontology(url: str | None = None) -> tuple[StorageLayer, Ontology, AgentTools]` in `src/query_assistant/ontology_db.py` (default URL `postgresql://ontology:ontology@localhost:5433/c360_ontology`, embeddings enabled).

- [ ] **Step 1: Write failing live test** (`RUN_LIVE=1`): after the script has run, `list_concepts()` contains `src_transactions`, `dim_transactions`, `dim_customers`, `dim_account_tx_agg`; `describe_concept("dim_transactions")` lists a `transacted_at` column; the raw source table (dbt source `cdc.transactions`) is a concept.
- [ ] **Step 2:** Run it. Expected: FAIL (database absent).
- [ ] **Step 3:** Write the script: ensure the container is up (`scripts/start_postgresql.sh`), create the database if missing via `container exec ... psql`, then `uv run streamhouse-build --dbt-path ../../streamhouse_c360_demo/pipelines --db-url <url> --replace --env-file ../../streamhouse_c360_demo/apps/backend/.env` with Schema Registry subjects only when the registry variables are set. Implement `ontology_db.open_ontology`.
- [ ] **Step 4:** Run the script, then the live test. Expected: PASS. If dotted names such as `cdc.public.transactions` or `source()` references break extraction, fix the parent extractor test-first (failing test in the parent suite, then fix, then the parent suite `uv run pytest` from the parent folder stays green) and note the fix in `notes.md`. Record whether `find_join_path("dim_customers", "dim_transactions")` is found.
- [ ] **Step 5:** Review checkpoint.

### Task 5: QueryAssistant with three arms

**Files:**
- Create: `src/query_assistant/query_assistant.py`, `tests/test_query_assistant.py`, `tests/fakes.py`

**Interfaces:**
- Consumes: `AgentTools` (parent); `SnapshotRunner` (Task 1); `LLMConfig`, `config_from_env` (parent `streamhouse_ontology.enrichment.llm`).
- Produces: `Arm = Literal["none", "ddl", "ontology"]`; `extract_sql(text: str) -> str | None` (first ```sql fence, else the first SELECT/WITH statement, else None); `@dataclass Attempt(sql: str | None, error: str | None)`; `@dataclass AssistantResult(sql: str | None, attempts: list[Attempt])`; `class QueryAssistant(model, arm: Arm, execute: Callable[[str], None], tools: AgentTools | None = None, schema_ddl: str = "", max_retries: int = 2)` with `ask(question: str) -> AssistantResult`; `build_model(config: LLMConfig)` returning an Agno `OpenAILike` model with thinking disabled when configured; `ddl_for_tables(runner: SnapshotRunner, tables: list[str]) -> str`.

- [ ] **Step 1: Write failing tests** with a fake Agno-compatible model: `test_extract_sql_from_fence_and_bare_select_and_none`, `test_none_arm_has_no_tools_and_no_schema_in_prompt`, `test_ddl_arm_prompt_contains_schema_ddl_and_no_tools`, `test_ontology_arm_registers_the_six_agent_tools`, `test_prompt_wording_identical_across_arms_except_context` (assert the shared instruction text is the same string), `test_retry_feeds_back_execution_error` (first SQL fails with an error, second prompt contains that error text), `test_stops_after_max_retries_and_returns_last_sql`, `test_stops_at_first_success`, `test_no_sql_in_answer_counts_as_failed_attempt`, `test_reference_sql_never_in_prompt` (the assistant does not receive cases).
- [ ] **Step 2:** Run `uv run pytest tests/test_query_assistant.py -v`. Expected: FAIL.
- [ ] **Step 3:** Implement. The Agno `Agent` is built per arm: tools only in the ontology arm (pass the bound `AgentTools` methods); one shared system instruction (Flink SQL, answer with a single SELECT in a ```sql fence, Confluent Cloud conventions). `execute` is the cheap execution used only for retry feedback; scoring re-runs the final SQL independently. If tool calling proves unusable with the 9B model, add the fallback from the spec (inject `describe_concept` output for `search_semantic` hits) behind a constructor flag and record which mode produced the results.
- [ ] **Step 4:** Run `uv run pytest -v`. Expected: pass. Review checkpoint.

### Task 6: Runner, report and CLI

**Files:**
- Create: `src/query_assistant/run.py`, `src/query_assistant/report.py`, `tests/test_report.py`, `tests/test_run.py`
- Modify: `pyproject.toml` (script `query-assistant = "query_assistant.run:main"`)

**Interfaces:**
- Consumes: Tasks 1 to 5.
- Produces: `summarize(runs: list[ScoredRun]) -> dict[str, dict[str, tuple[int, int]]]` (arm to layer to (passed, total), infra errors excluded); `render_report(runs, cases) -> str` (per-arm table of counts and percentages, infra error count, and per case and arm the first failing layer with the SQL of the first failing run); `run_cases(cases, arms, k, assistant_factory, runner, ontology) -> list[ScoredRun]`; typer commands `query-assistant ask QUESTION --arm ARM` (prints the SQL and, with `--execute`, the result) and `query-assistant run --cases PATH --arms none,ddl,ontology --k 3 --env-file PATH -o REPORT.md`.

- [ ] **Step 1: Write failing tests:** `test_summarize_counts_per_layer_and_excludes_infra_errors`, `test_render_report_shows_counts_not_only_percentages`, `test_report_lists_first_failing_layer_and_sql`, `test_report_contains_no_secret_values` (secret in a fake error message is redacted), `test_run_cases_runs_k_times_per_arm_and_case`, `test_run_cases_skips_case_with_empty_reference_and_says_so`, `test_ask_command_prints_sql` (typer `CliRunner`, fake assistant).
- [ ] **Step 2:** Run `uv run pytest tests/test_report.py tests/test_run.py -v`. Expected: FAIL.
- [ ] **Step 3:** Implement. Reference results computed once per case before the arms run; an `EmptyReferenceError` case is skipped and listed in the report.
- [ ] **Step 4:** Run `uv run pytest -v`. Expected: pass. Review checkpoint.

### Task 7: Cases, live comparison and write-up

**Files:**
- Create: `cases.jsonl`, `README.md`, `results/2026-11-20-run.md`
- Modify: `notes.md`, repo-root `README.md` (section for the demo), `docs/2026-11-18-ontology-plan.md` (pointer to the demo)

**Interfaces:**
- Consumes: everything above.
- Produces: 10 to 15 cases covering the hero case (`avg_tx_per_month`: "What is the average number of transactions per month for customer {customer_id}?", scalar compare, reference over non-cancelled transactions from `src_transactions` grouped by calendar month, averaged over months with at least one transaction), single-table aggregates, customer to transaction joins, time windows, and one trap per table family (raw CDC table with string timestamps, CANCELLED rows, `src_` versus `dim_` choice).

- [ ] **Step 1:** Pick a real `customer_id` with several months of history using a snapshot query through `SnapshotRunner`; write `cases.jsonl` with that id in `params`. The cases are written from the c360 tables and the business questions, not from the ontology.
- [ ] **Step 2: Failing test** `tests/test_cases_file.py::test_every_reference_runs_and_is_nonempty` (live, `RUN_LIVE=1`): loads `cases.jsonl`, runs every reference through the runner, asserts non-empty results and that every `expect_tables` name is a concept in `c360_ontology`. Run it. Expected: FAIL until the cases are valid; fix the cases, not the test.
- [ ] **Step 3:** Run the comparison: `set -a; source ../../streamhouse_c360_demo/apps/backend/.env; set +a; uv run query-assistant run --cases cases.jsonl --arms none,ddl,ontology --k 3 -o results/2026-11-20-run.md`. Expected: a report with counts per arm and layer; infra errors, if any, listed separately.
- [ ] **Step 4:** Write `README.md` with the report table, the hero case SQL per arm, what the result does and does not show (one model, small sample, tool-calling mode used), and how to rerun. Update `notes.md`, the root `README.md` section and the plan pointer. Report honestly if the ontology arm does not win.
- [ ] **Step 5:** Run `uv run pytest -v` in `query-assistant-demo/` and `uv run pytest` in the parent. Expected: both green, live tests skipped. Review checkpoint.

---

## Self-review

- Spec coverage: QueryAssistant and three arms (Task 5), JSONL cases with reference SQL (Tasks 2, 7), layered scoring (Task 3), snapshot execution through confluent-sql with SELECT guard and timeout (Task 1), c360 ontology in `c360_ontology` (Task 4), K runs and retry budget identical across arms (Tasks 5, 6), counts in the report (Task 6), risks: snapshot mechanism (Task 1 spike), dotted names (Task 4), tool-calling fallback (Task 5), small sample (Task 6, 7).
- Confirmed by the user: the ddl arm gets DDL only for the domain tables in the ontology, never Kafka Connect topics (`my_connect_*`) or other infrastructure tables, so both context-bearing arms see the same table set. Note it in the README.
- Names checked across tasks: `SnapshotRunner.run`, `SnapshotResult`, `InfraError`, `Case`, `ScoredRun`, `score_sql`, `AssistantResult`, `QueryAssistant.ask`, `open_ontology` are used identically wherever consumed.
