## Agent skills

### Issue tracker

Issues live in GitHub Issues (`gh` CLI). See `.agents/issue-tracker.md`.

### Triage labels

Default five-role vocabulary (`needs-triage`, `needs-info`, `ready-for-agent`, `ready-for-human`, `wontfix`). See `.agents/triage-labels.md`.

### Domain docs

Single-context. See `.agents/domain.md`.

## Layout

```
src/streamhouse_ontology/
  extractors/   dbt, Flink SQL and Schema Registry extractors, shared SQL and schema parsing
  sqlglot_flink/  vendored Flink dialect for sqlglot
  ontology/     dataclasses (Entity, Relationship, FlinkMetadata, Ontology)
  storage/      PostgreSQL schema and connection helpers
  cli/          streamhouse-build, -enrich, -validate, -export, -tools
skills/         agent skills (SKILL.md) that drive streamhouse-tools; link them into an agent
scripts/        start_postgresql.sh
tests/          pytest suite (run from this directory)
docs/           design, plan and USAGE.md walkthrough
```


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

