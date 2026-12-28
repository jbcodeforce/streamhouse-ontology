# Does the ontology help an agent write Flink SQL?

A measured comparison, run on the streamhouse_c360_demo pipeline deployed on Confluent Cloud. An Agno agent, the `QueryAssistant`, turns a plain-English business question into one Flink SQL query. The same model answers the same questions in three arms, and each final query is executed as a snapshot query and compared with the result of a reference query.

Tests gave 97% right answers with the ontology against 62% with DDL and 14% with no context. 

## The three arms

All arms share the model (Ornith-1.5-9B-MLX-8bit on a local oMLX server), the instructions, the retry budget (2 retries, the cluster error is fed back) and the question. They differ in what the model is given:

- none: the question only.
- ddl: the question plus `SHOW CREATE TABLE` of the domain tables, with the names the cluster uses.
- ontology: the question plus six tools over the stored c360 ontology (`list_concepts`, `describe_concept`, `find_join_path`, `search_semantic`, `get_table_ddl`, `validate_flink_sql`).

The ontology was built from the c360 dbt project, the DDL of the raw CDC tables and the Schema Registry subjects, never from the questions (`scripts/build_c360_ontology.sh`). It has types, lineage, primary keys, topics, changelog modes and the Confluent Cloud default watermark. It has no synonyms, metrics or join paths: the dbt project has none, and approved enrichments do not yet change the ontology. This run therefore tests a typed catalog with lineage, not the full enrichment story.

## How a query is scored

Each run is graded in layers: it parses (sqlglot Flink dialect), it passes the ontology checks, it executes as a snapshot query on Confluent Cloud, and its result equals the reference result (`matches`). `executes` and `matches` are the evidence. The ontology layer is the ontology's own validator, so it is shown but not counted as evidence of quality. An outage or a model timeout is an infrastructure error and is left out of the rates.

## Results

12 questions (`cases.jsonl`), 3 runs per question and arm, 108 runs each, 2026-11-20, same model and settings. Run 1: [results/2026-11-20-run.md](results/2026-11-20-run.md), run 2: [results/2026-11-20-run2.md](results/2026-11-20-run2.md) (full reports with the failing SQL per case), with one line per run in the `.log` files next to them.

Runs whose final query returned the reference answer (`matches`):

| arm | run 1 | run 2 |
| --- | --- | --- |
| none | 5/36 (14%) | 5/36 (14%) |
| ddl | 24/35 (69%) | 21/34 (62%) |
| ontology | 22/35 (63%) | 35/36 (97%) |

Run 2, all layers:

| arm | parses | ontology | executes | matches |
| --- | --- | --- | --- | --- |
| none | 36/36 | 0/36 | 5/36 | 5/36 (14%) |
| ddl | 34/34 | 3/34 | 32/34 | 21/34 (62%) |
| ontology | 36/36 | 33/36 | 36/36 | 35/36 (97%) |

Infrastructure errors are not counted: 1 in the ddl and 1 in the ontology arm in run 1, 2 in the ddl arm in run 2. Some of these may not have been outages: while building the Claude driver I found that the runner filed a statement the cluster refuses with an unusual message (for example a query on `INFORMATION_SCHEMA`) as an infrastructure error, when it is the SQL's fault. That is fixed for later runs, and the messages of these four runs were not kept. If all four counted as failures, run 1 would read ddl 24/36 and ontology 22/36, and run 2 ddl 21/36 (58%) with the ontology arm unchanged at 35/36, since it had no infrastructure error in run 2. The conclusions stand. The ontology layer is the ontology's own validator; it now also flags raw and staging tables when a curated one exists, which is why the ddl arm, whose tables are mostly raw, scores low on it. It is shown but not counted as evidence.

Right answers per question, run 1 then run 2:

| case | none | ddl | ontology |
| --- | --- | --- | --- |
| avg_tx_per_month (hero) | 0/3, 0/3 | 0/3, 0/3 | 0/3, 3/3 |
| tx_count_total | 0/3, 0/3 | 3/3, 3/3 | 3/3, 3/3 |
| customer_count | 0/3, 1/3 | 3/3, 2/3 | 1/3, 3/3 |
| tx_count_customer | 1/3, 0/3 | 3/3, 2/3 | 3/3, 3/3 |
| total_spent_customer | 0/3, 0/3 | 1/3, 1/3 | 3/3, 3/3 |
| avg_amount_customer | 0/3, 0/3 | 3/3, 3/3 | 3/3, 3/3 |
| tx_per_channel | 2/3, 2/3 | 3/3, 3/3 | 3/3, 3/3 |
| top_merchant_category | 2/3, 1/3 | 3/3, 0/3 | 0/3, 2/3 |
| tx_count_nov_2026_customer | 0/3, 0/3 | 0/2, 1/2 | 2/2, 3/3 |
| tx_count_2024 | 0/3, 0/3 | 2/3, 2/2 | 1/3, 3/3 |
| customer_name_tx_counts | 0/3, 0/3 | 0/3, 1/3 | 0/3, 3/3 |
| cards_per_brand | 0/3, 1/3 | 3/3, 3/3 | 3/3, 3/3 |

### The hero question

"What is the average number of transactions per month for customer X?" The right answer is 14.0 (one transaction in 2024-01, 27 in 2026-11). In run 1 no arm got it. In run 2 the ontology arm got it in 3 of 3 runs, with queries like

```sql
SELECT COUNT(*) / COUNT(DISTINCT transaction_month) AS avg_transactions_per_month
FROM dim_transactions
WHERE customer_id = '00000000-0000-0000-0000-012345678902'
```

That result matches, but the query is fragile: it uses integer division (28 / 2 happens to be exact) and `transaction_month` is the month of the year, so a customer active in the same month of two years would be miscounted. The result comparison cannot see that. The none and ddl arms never found it.

## What changed between the runs

Run 1 showed the ontology steering the agent to a table name the cluster rejects: it called the raw CDC table `transactions` where the cluster calls it `cdc.public.transactions`, and its validator flagged the real name as unknown. Two changes to the ontology tools followed, both general and not specific to a question:

- The ontology records the name of each table on the cluster (a dbt source's `identifier`; for a table known only from the registry, its topic). DDL, join paths, lineage, search results and the validator use that name, and the validator now warns when SQL uses a table name that is not on the cluster.
- Tables have a layer: gold (`dim_`, `fct_`), silver (`src_`, `stg_`) or bronze (dbt sources). A business term such as "transactions" resolves to the most curated table with that meaning, here `dim_transactions`, not the raw `cdc.public.transactions`; asking for a raw table by its exact name still returns it, with a pointer to the curated one. Search ranking prefers curated tables among near-equal matches, and the validator warns when a raw table is used while a curated one exists. Layers come from the dbt naming convention.

The prompts did not change; the improvement comes from what the tools return.

## What the results do and do not show

- Context matters most: with no schema, 5 of 36 answers run and are right in both runs.
- Run-to-run noise is large at this size. The none arm is identical in both runs. The ddl arm, unchanged, moved from 24 to 21 right answers, and single questions swing from 3 of 3 to 0 of 3 (`top_merchant_category` in the ddl arm). Differences of a few runs mean nothing; the ontology arm's gain (22 to 35 of 36) is much larger than that, and it comes from 5 questions improving (the hero, `customer_count`, `top_merchant_category`, `tx_count_2024`, `customer_name_tx_counts`) while 7 stayed the same and none got worse.
- The fixes were found by reading run 1's failures on these same 12 questions. They are general in nature, but a measured improvement on the questions that suggested them proves less than one on questions written afterwards. The next step that would settle it is a new set of questions, written without looking at these results.
- The ontology arm is compared with a ddl arm that holds exact types from the cluster, but only raw and staged tables as they exist. A ddl arm that also knew which tables are curated would be a fairer rival, and is what the ontology adds.
- Result matching has blind spots: the one miss of the ontology arm (`top_merchant_category`) returned the right category plus its count and was rejected for the extra column, and the hero query above is right by luck of the data.
- One small model (9B). Data: 211 transactions, 10 customers, mostly one month, all `COMPLETED`. 12 questions written by me. The ontology has no descriptions, synonyms or metrics (approved enrichments are not applied), so it is a typed catalog with lineage, keys, layers and cluster names.
- A malformed tool call counts against the arm; an outage or timeout does not.

## Held-out questions and Claude

- `cases_heldout.jsonl`: 9 more questions, to confirm the second run on questions that were not used to find the fixes. They were written after both rounds, so they are not blind: the topics were chosen from the data and from what the first set did not cover, not from what any arm got wrong. Three need data from two tables (`total_spent_by_segment`, `transactions_per_card_brand`, `avg_credit_score_online_buyers`). Run them with `--cases cases_heldout.jsonl`; their references were checked on the cluster.
- `skills/flink-sql-with-ontology/SKILL.md` (at the repository root, see [skills/README.md](../../skills/README.md)): a skill that teaches Claude to write Flink SQL from a business question with the ontology: look the terms up, use the cluster `table_name` and the most curated table, find join keys, validate, follow the Flink syntax rules. It drives `streamhouse-tools` (`concepts`, `describe`, `join-path`, `ddl`, `search`, `validate`; JSON output; database from `$ONTOLOGY_DB_URL`), a command line over the same agent tools, installed with the parent project.
- `query-assistant run-claude` repeats the three arms with Claude Code (`claude -p`) as the model, scored by the same layers and report:
  - `none` and `ddl`: Claude gets no tools and no skills (`--tools ""`, `--disable-slash-commands`); `ddl` adds the cluster DDL to the instructions.
  - `ontology`: Claude gets the skill and a Bash limited to `streamhouse-tools`; nothing in the prompt mentions the ontology, so the skill has to trigger by its description.
  - Every arm gets the same instructions and the same retry rule (a failing query goes back with the cluster error, in the same session). Claude runs in an empty temporary directory with user-level settings left out and none of the cluster credentials in its environment. The report ends with a usage table: calls, tool calls, calls that used the skill, cost.

```bash
set -a; source ../../streamhouse_c360_demo/apps/backend/.env; set +a      # or --env-file
uv run query-assistant run-claude --cases cases_heldout.jsonl --arms none,ddl,ontology --k 1 --model sonnet -o results/claude.md
```

### Held-out results with Claude (sonnet, 1 run per arm, 2026-11-23)

[results/2026-11-23-claude-heldout.md](results/2026-11-23-claude-heldout.md), one line per run in the `.log` next to it. Right answers (`matches`):

| arm | parses | ontology | executes | matches | cost |
| --- | --- | --- | --- | --- | --- |
| none | 7/7 | 0/7 | 4/7 | 0/7 (0%) | $0.29 |
| ddl | 9/9 | 4/9 | 9/9 | 6/9 (67%) | $0.11 |
| ontology | 8/8 | 6/8 | 8/8 | 8/8 (100%) | $0.47 |

- The skill was used in 9 of 9 ontology-arm calls (42 tool calls), with nothing in the prompt pointing at it. All three join questions that were scored were right in the ontology arm; `avg_credit_score_online_buyers` was one of the three infrastructure errors.
- The ddl arm missed `total_spent_by_segment` (it answered from the profile table `fct_c360_profile` instead of joining), `credit_transaction_count` and `total_account_balance`. The none arm keeps probing `INFORMATION_SCHEMA`, which the cluster refuses, or guesses the raw `cdc.public.*` tables.
- Three runs (1 ontology, 2 none) were infrastructure errors and are not counted; their messages were not kept, so I cannot say whether they were real outages. If they count as failures: none 0/9, ontology 8/9, ddl unchanged.
- The ontology check flagged the joins `dim_transactions`-`dim_customers` and `dim_transactions`-`src_cards` as unknown even though both queries returned the right answer: the ontology holds no join paths, since the dbt project declares no relationships. That is a gap in the ontology, not a model error.
- Limits: 9 questions, one run per arm, one Claude model, questions written after the earlier rounds (not blind). 8 of 8 is encouraging, not conclusive. The first attempt failed at once because the PostgreSQL container was stopped, so no question ran; the numbers above are from the rerun.

Before that, a smoke test (3 questions, one run per arm) had checked the pipeline: skill used in 3 of 3 calls, 13 tool calls, 3 of 3 right answers, about $0.17.

## Rerun

Local settings (ontology database, embedding server, chat model) live in a git-ignored `.env` at the root of the repository: copy `.env.example` to `.env` and adjust it. The CLIs find it from the working directory upward. The Confluent Cloud settings stay in the c360 project and are loaded into the shell, or passed with `--env-file`. A variable already set in the shell wins over `.env`, and `ONTOLOGY_DB_URL` is read before `DATABASE_URL`, so the c360 file's own `DATABASE_URL` is never used for the ontology.

```bash
cp ../.env.example ../.env                           # once; then edit the model names and URLs
set -a; source ../../streamhouse_c360_demo/apps/backend/.env; set +a      # or pass --env-file
./scripts/build_c360_ontology.sh                     # ontology database c360_ontology (needs the pgvector container)
uv run query-assistant run --cases cases.jsonl --arms none,ddl,ontology --k 3 -o results/run.md

uv run query-assistant ask "How many customers do we have?" --arm ontology --execute --env-file <c360 .env>
uv run pytest                                          # offline tests
RUN_LIVE=1 uv run pytest                               # also the live checks (cluster, ontology database, LLM)
```

Each run of 108 questions took about 30 minutes on a local 9B model.

## Layout

- `src/query_assistant/query_assistant.py`: the assistant and its arms. `snapshot.py`: SELECT-only guard and Confluent Cloud snapshot runner (confluent-sql). `cases.py`, `scoring.py`, `report.py`, `run.py`: cases file, the four layers, the report and the CLI. `ontology_db.py`: opens `c360_ontology`.
- `cases.jsonl`: the questions with their reference SQL. `results/`: the report and the per-run log.
- Design and plan: `docs/superpowers/specs/2026-11-20-query-assistant-demo-design.md` and `docs/superpowers/plans/2026-11-20-query-assistant-demo.md` in the parent folder (kept local, see the repo `.gitignore`).
