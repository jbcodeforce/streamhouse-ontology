# Streamhouse Ontology: Design Document

**Date:** 2026-11-18  
**Status:** Design (awaiting approval)

## Intent and Why

Build an ontology layer for Kafka/Flink data pipelines that enables LLM agents to generate semantically correct Flink SQL. Rather than schema-only understanding, the ontology captures business semantics (from dbt), streaming execution constraints (from Flink SQL), and data structure (from Schema Registry), stored in both relational and vector layers for precise and semantic queries.

The agent uses both precise lookups (database) and semantic search (vector store) to understand not just *what* columns exist, but *what they mean* and *how they relate* in a streaming context.

**Reference:** [Your Agent Knows SQL But Doesn't Understand Your Data](https://agentnativedev.medium.com/your-agent-knows-sql-but-doesnt-understand-your-data-d580492f531e)

## Goals, Non-Goals, Anti-Goals

**Goals:**
- Extract ontology facts from three sources: dbt models (business logic), Flink SQL (streaming transforms), Schema Registry (final schema)
- Use Claude (LLM) to enrich the ontology with inferred relationships, synonyms, and business metrics (draft), then human review/approve before persisting (certify)
- Store structured relationships and embeddings in PostgreSQL + pgvector
- Extend Ossie ontology format with streaming-specific custom properties (primary keys, event-time, watermark, changelog mode)
- Build agent tools (Python API) for semantic and structural queries: list concepts, describe, find joins, semantic search, get DDL
- Validate agent-generated SQL deterministically against golden queries (20–30 test cases)

**Non-Goals:**
- Build a general dbt adapter (assume dbt models are already deployed and documented)
- Create a Flink SQL IDE or query builder UI
- Handle real-time ontology sync (extract once per pipeline deployment, not live updates)
- MCP server wrapper (future enhancement; focus on Python API first)

**Anti-Goals:**
- Ontology as hand-curated metadata repository (should be automatically extracted from code)
- Using Ossie without understanding its extension mechanism (must validate against official repo first)
- Embedding every ontology fact in vectors (only semantically meaningful items: business terms, metrics, relationships)

## Constraints

**Technical:**
- Python 3.11+ with `uv` for dependency management (per AGENTS.md)
- dbt repository structure follows Confluent dbt conventions (models/, macros/, data_tests/)
- Flink SQL extracted from pipeline definition (assumed available as SQL text or AST)
- Schema Registry REST API for Avro/JSON schema pull
- PostgreSQL + pgvector for structured ontology and embeddings
- LLM: OpenAI-compatible API (Claude, local oMLX/vLLM, etc.); for local dev, Mistral-7B or Llama2-13B via omlx

**Domain:**
- Ontology validation against `streamhouse_c360_demo` as reference (a real dbt + Flink pipeline)
- Ontology scope = one Kafka sink topic and its upstream lineage (not all topics in a cluster)
- Streaming model: Flink SQL, not Spark or other engines

**Timeline/Scale:**
- Initial build: single-schema extraction and enrichment
- Evaluation: 20–30 golden Flink SQL questions on bounded data

## Chosen Approach: B (Pluggable Extractors + Split Storage)

**Architecture:**

```
┌─────────────────────────────────────────────────────────────┐
│  Extractors (independent modules)                           │
├─────────────┬──────────────────────┬──────────────────────┤
│ dbt         │ Flink SQL            │ Schema Registry      │
│ extractor   │ extractor            │ extractor            │
└──────┬──────┴────────────┬─────────┴──────────┬───────────┘
       │                   │                    │
       ▼                   ▼                    ▼
   ┌──────────────────────────────────────────────┐
   │  Ontology Builder                            │
   │  (merge + validate structure)                │
   └──────────────────────────────────────────────┘
       │
       ▼
   ┌──────────────────────────────────────────────┐
   │  Agno Enrichment Workflow (Draft Phase)      │
   │  - Multiple agents: joins, synonyms, metrics │
   │  - OpenAI-compatible LLM API                 │
   │  - Generate suggestions with reasoning       │
   └──────────────────────────────────────────────┘
       │
       ▼
   ┌──────────────────────────────────────────────┐
   │  Interactive Review CLI (Certify Phase)      │
   │  - Accept/reject/edit agent suggestions      │
   │  - Persist only approved enrichments         │
   └──────────────────────────────────────────────┘
       │
       ▼
   ┌──────────────────────────────────────────────┐
   │  PostgreSQL + pgvector                       │
   │  - Ossie ontology + streaming extensions     │
   │  - Embeddings for semantic search            │
   │  - Approved enrichment metadata              │
   └──────────────────────────────────────────────┘
       │
       ▼
   ┌──────────────────────────────────────────────┐
   │  Agent Tools (Python API)                    │
   │  - list_concepts()                           │
   │  - describe_concept(name)                    │
   │  - find_join_path(a, b)                      │
   │  - search_semantic(query)                    │
   │  - get_table_ddl(entity)                     │
   │  - validate_flink_sql(sql)                   │
   └──────────────────────────────────────────────┘
       │
       ▼
   Agent (writes Flink SQL)
```

**Why B over alternatives:**
- **Independent extractors** = each can be unit-tested and validated against its own source (dbt parser, Flink SQL AST, Schema Registry API)
- **Split storage** = database for structure (joins, lineage), vector store for semantics (what does "revenue" mean?)
- **Modular** = extractors can be swapped or extended without touching storage

## How We'll Build It (Decisions Made)

1. **Code structure:** Modular separation of concerns
   - **Python CLI:** Extractors, ontology builder, agent tools, validation harness
   - **Agno workflow:** Enrichment loop (LLM calls + human review) with orchestrated agents
   - Each extractor is a CLI command; enrichment is an interactive workflow

2. **Extraction order:** dbt → Flink SQL → Schema Registry (each informs the next)
   - dbt models define business entities and relationships
   - Flink SQL shows how they're joined and transformed
   - Schema Registry provides final column types and nullable/key structure

3. **Ontology format:** Ossie + custom streaming extensions
   - Use Ossie's EntityType, ValueType, relationships as-is
   - Add streaming-specific custom properties (Ossie supports this): `{primary_key, event_time, watermark, changelog_mode, topic_name}`
   - Store as JSON in PostgreSQL, queryable and extensible

4. **Storage architecture:** PostgreSQL + pgvector (single system)
   - `ontology_entities` (from dbt models + schema types)
   - `ontology_relationships` (from Flink joins + schema references)
   - `ontology_embeddings` (pgvector column, generated from descriptions)
   - `flink_metadata` (extensions: primary_key, event_time, changelog_mode, topic_name)
   - `enrichment_metadata` (LLM-suggested joins, synonyms, metrics — human-approved only)
   - Embedding model: `sentence-transformers/all-MiniLM-L6-v2` (lightweight, good for semantic search)

5. **LLM-based enrichment workflow (Agno agents + human review):**
   - After extraction, spawn Agno agents to infer missing relationships, synonyms, metrics (draft phase)
   - Each enrichment type (joins, synonyms, metrics) may be a separate agent for clarity
   - Human reviews agent suggestions via interactive CLI, approves/rejects/edits
   - Only approved enrichments are persisted; drafts are discarded
   - **LLM flexibility:** Works with Claude (via API), local models (Ollama, vLLM), or any OpenAI-compatible endpoint

6. **Agent tools interface:** Python API (not MCP server initially)
   - `list_concepts()` → returns entity names and types
   - `describe_concept(name)` → returns full Ossie + streaming properties
   - `find_join_path(table_a, table_b)` → returns join path (SQL or relationship chain)
   - `search_semantic(query)` → pgvector semantic search (e.g., "revenue metrics")
   - `get_table_ddl(entity)` → Flink CREATE TABLE statement
   - `validate_flink_sql(sql)` → dry-run against Flink, return errors or approval
   - **Future:** wrap these in MCP server for broader agent compatibility

## What's Left to the Builder

**Python CLI modules:**
- **dbt extractor:** Parse `dbt_project.yml`, read model YAML metadata, build entity/relationship graph
- **Flink SQL extractor:** Parse Flink SQL DDL and DML, extract joins, window functions, watermarks
- **Schema Registry extractor:** Call REST API, parse Avro/JSON schemas, infer nullable/key structure
- **Ontology builder:** Merge extracted entities and relationships, validate Ossie format
- **PostgreSQL schema:** Define tables for ontology entities, relationships, embeddings, enrichment
- **Embedding pipeline:** Use `sentence-transformers`, generate and store embeddings in pgvector
- **Agent tools (Python API):** Implement query tools for list, describe, find_join_path, search_semantic, get_ddl, validate_sql

**Agno enrichment workflow:**
- **Join inference agent:** Parse ontology, infer join paths from naming and structure
- **Synonym agent:** Suggest column aliases and business term mappings
- **Metrics agent:** Propose metric definitions (sum, count, avg, etc.)
- **Review orchestrator:** Manage agent outputs, display to human, persist approvals

**Testing & validation:**
- **Test harness:** Create 20–30 golden Flink SQL queries, test agent-generated SQL deterministically
- **Validation script:** Run against `streamhouse_c360_demo`, measure success (SQL match vs. error rate)

## Risks and Unknowns

1. **Flink SQL parsing:** Parsing arbitrary Flink SQL correctly is non-trivial. May need a full SQL parser or lean on existing tools (Flink's own parser if available).
2. **dbt metadata extraction:** Assumes dbt models are well-documented. Poor documentation = poor ontology. May need supplemental prompts to Claude for enrichment.
3. **pgvector scaling:** Initial design assumes single schema; scaling to 10+ schemas may need index tuning or partitioning strategy.
4. **Agent SQL generation:** Generating *correct* Flink SQL is hard; validation relies on Flink dry-run, which may be slow or require cluster access.

## Success Criteria

- All extractors produce valid Ossie output (validated against schema)
- Agent generates SQL that passes 80%+ of golden test cases (deterministic, no LLM judge)
- Semantic search finds relevant columns (manual spot-check: query "revenue", verify results include order_total, amount, etc.)
- MCP server responds in <1s to typical queries

---

**Next step:** Builder review, then move to detailed plan.
