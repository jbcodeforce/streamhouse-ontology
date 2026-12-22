# Streamhouse Ontology Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Build an ontology extraction and enrichment system that enables LLM agents to generate semantically correct Flink SQL by capturing business logic (dbt), streaming semantics (Flink), and schema structure (Kafka), stored in PostgreSQL + pgvector.

**Architecture:** Three independent extractors (dbt, Flink SQL, Schema Registry) feed into an ontology builder that merges them into Ossie format with streaming extensions. An Agno-based enrichment workflow uses LLM agents to infer relationships and suggest metrics, with human review before persistence. Agent tools provide Python API for semantic and structural queries; a test harness validates against golden Flink SQL queries on bounded data.

**Tech Stack:** Python 3.11+ (uv), PostgreSQL + pgvector, Apache Ossie, sentence-transformers, Agno for workflows, OpenAI-compatible LLM API (local or cloud)

**Spec:** `docs/2026-11-18-ontology-design.md`

## Global Constraints

- Python 3.11+ with `uv` for dependency management
- PostgreSQL + pgvector for all storage (no separate vector store)
- OpenAI-compatible LLM API (Ollama local, Claude via API, etc.)
- Flink 2.4+, Confluent Cloud or Community Edition 8.2.0+
- Apache Ossie
- dbt models assumed to follow Confluent conventions (models/, macros/, data_tests/)
- Initial build targets single Kafka sink topic and its upstream lineage
- Validation against `../streamhouse_c360_demo/pipelines/models` as reference
- Test-driven: unit tests first in `tests/`, pytest + pytest-mock for mocking

## Review Focus

1. **Empty or malformed dbt metadata:** dbt models with missing doc strings or broken YAML should not crash extractor; should log warnings and skip enrichment for that entity.
2. **Circular join relationships:** If Flink SQL or inference suggests joins that form cycles, they must be detected and flagged (not persisted) so agent tools don't generate infinite loop queries.
3. **Null/missing Flink event-time column:** Ontology must mark tables without event-time as unsafe for temporal joins; agent tools should refuse to generate joins without validating event-time presence.
4. **Vector embedding of incomplete descriptions:** If a column has no doc string and no LLM suggestion, its embedding should be generated from column name alone (not null); search must still work.
5. **Agent validation without cluster access:** Flink SQL validation may fail if cluster is unavailable; validation tool must gracefully degrade (parse-only check) rather than error.

---

## File Structure

```
streamhouse-ontology/
├── src/streamhouse_ontology/
│   ├── __init__.py
│   ├── extractors/
│   │   ├── __init__.py
│   │   ├── base.py              # ExtractorBase abstract class
│   │   ├── dbt_extractor.py     # dbt models → entities + relationships
│   │   ├── flink_sql_extractor.py # Flink SQL → joins, transforms, watermarks
│   │   └── schema_registry_extractor.py # Avro/JSON schemas → field types, keys
│   ├── ontology/
│   │   ├── __init__.py
│   │   ├── models.py            # Ossie dataclasses + streaming extensions
│   │   └── builder.py           # Merge extracted data into unified ontology
│   ├── storage/
│   │   ├── __init__.py
│   │   ├── db.py                # PostgreSQL connection, migrations
│   │   ├── queries.py           # SQL query helpers (insert, search)
│   │   └── schema.sql           # PostgreSQL schema definition
│   ├── agent/
│   │   ├── __init__.py
│   │   ├── tools.py             # list_concepts, describe, find_join_path, search_semantic, get_ddl, validate_sql
│   │   └── validator.py         # Flink SQL validation (dry-run or parse-only)
│   ├── embedding/
│   │   ├── __init__.py
│   │   └── pipeline.py          # Generate embeddings via sentence-transformers, store in pgvector
│   └── cli/
│       ├── __init__.py
│       ├── extract.py           # CLI: extract dbt/Flink/Schema Registry
│       ├── build.py             # CLI: build unified ontology
│       └── validate.py          # CLI: validate golden queries
├── workflows/
│   ├── __init__.py
│   ├── enrichment.py            # Agno orchestrator for enrichment workflow
│   └── agents/
│       ├── __init__.py
│       ├── joins_agent.py       # Agent: infer join relationships
│       ├── synonyms_agent.py    # Agent: suggest column synonyms/descriptions
│       └── metrics_agent.py     # Agent: propose metric definitions
├── tests/
│   ├── __init__.py
│   ├── test_extractors.py       # Unit tests for dbt, Flink, Schema Registry extractors
│   ├── test_ontology.py         # Unit tests for ontology builder and models
│   ├── test_storage.py          # Unit tests for DB queries and migrations
│   ├── test_embedding.py        # Unit tests for embedding generation
│   ├── test_agent_tools.py      # Unit tests for agent tools (mocked DB)
│   ├── test_validation.py       # Unit tests for Flink SQL validator
│   └── test_golden_queries.py   # Integration test: golden Flink SQL against bounded data
├── pyproject.toml
├── uv.lock
├── notes.md                      # Research log (append as you work)
└── README.md                     # Final report
```

---

## Tasks

### Task 1: Project Setup & PostgreSQL Schema

Status: done (commit d692ee6).

**Files:**
- Create: `pyproject.toml`
- Create: `src/streamhouse_ontology/__init__.py`
- Create: `src/streamhouse_ontology/storage/schema.sql`
- Create: `src/streamhouse_ontology/storage/db.py`
- Create: `tests/__init__.py`
- Create: `tests/conftest.py` (pytest fixtures)

**Interfaces:**
- Produces: `PostgreSQL schema (ontology_entities, ontology_relationships, ontology_embeddings, flink_metadata, enrichment_metadata)`, `db.connect()`, `db.migrate()`

**Steps:**

- [x] **Step 1: Write pyproject.toml**

Configure for Python 3.11+, uv. Include dependencies: `psycopg[binary]`, `sentence-transformers`, `agno` (or equivalent for agents), `pytest`, `pytest-mock`. Create console script entry points for CLI commands:

```toml
[project.scripts]
streamhouse-extract = "streamhouse_ontology.cli.extract:main"
streamhouse-build = "streamhouse_ontology.cli.build:main"
streamhouse-enrich = "streamhouse_ontology.cli.enrich:main"
streamhouse-validate = "streamhouse_ontology.cli.validate:main"
```

- [x] **Step 2: Run `uv sync` to install dependencies**

Run: `uv sync --extra dev`
Expected: All dependencies installed, `.venv` created

- [x] **Step 3: Write PostgreSQL schema (schema.sql)**

Create tables:
- `ontology_entities` (id, name, type: "EntityType"|"ValueType", description, source: "dbt"|"schema_registry", created_at)
- `ontology_relationships` (id, source_entity_id, target_entity_id, relationship_type: "has_field"|"joins_to"|"references", metadata JSON, created_at)
- `ontology_embeddings` (entity_id, embedding pgvector(384), description_text)
- `flink_metadata` (entity_id, primary_key TEXT[], event_time_column, watermark_strategy, changelog_mode: "append"|"upsert", topic_name)
- `enrichment_metadata` (id, entity_id or relationship_id, suggestion_type: "join"|"synonym"|"metric", suggestion JSON, human_approved BOOL, approved_at, created_at)

- [x] **Step 4: Write db.py with connection and migration helpers**

Implement:
- `db.connect(host, port, user, password, dbname) -> Connection`
- `db.migrate(schema_sql_path)` - runs schema.sql if tables don't exist
- Helper: `db._fetch_one(query, params)`, `db._fetch_all(query, params)`, `db._execute(query, params)`

- [x] **Step 5: Write conftest.py with pytest fixtures**

Create fixtures:
- `@pytest.fixture db_conn()` - creates temp PostgreSQL database for tests, yields connection, tears down
- `@pytest.fixture sample_ontology()` - returns dicts of sample entities/relationships for testing

- [x] **Step 6: Run tests to verify setup**

Run: `uv run pytest tests/test_storage.py -v` (create a minimal test that just verifies schema tables exist)
Expected: PASS

- [x] **Step 7: Commit**

```bash
git add pyproject.toml src/streamhouse_ontology/__init__.py src/streamhouse_ontology/storage/ tests/
git commit -m "feat: project setup with PostgreSQL schema and db helpers"
```

---

### Task 2: Ontology Data Models (Ossie + Streaming Extensions)

Status: done (commit b978b35).

**Files:**
- Create: `src/streamhouse_ontology/ontology/models.py`

**Interfaces:**
- Produces: `Entity`, `EntityType`, `ValueType`, `Relationship`, `RelationshipType`, `FlinkMetadata`, `Ontology` (dataclasses)

**Steps:**

- [x] **Step 1: Write dataclasses for Ossie ontology**

Define:
```python
@dataclass
class Entity:
    id: str
    name: str
    type: Literal["EntityType", "ValueType"]
    description: str
    source: Literal["dbt", "schema_registry"]
    iri: str = None  # Ossie IRI prefix

@dataclass
class Relationship:
    id: str
    source_entity_id: str
    target_entity_id: str
    type: Literal["has_field", "joins_to", "references", "is_a"]
    metadata: dict = None  # arbitrary Ossie properties

@dataclass
class FlinkMetadata:
    entity_id: str
    primary_key: list[str]
    event_time_column: str = None
    watermark_strategy: str = None  # e.g., "row_time - INTERVAL '5' SECOND"
    changelog_mode: Literal["append", "upsert"] = "append"
    topic_name: str = None

@dataclass
class Ontology:
    entities: list[Entity]
    relationships: list[Relationship]
    flink_metadata: dict[str, FlinkMetadata]  # keyed by entity_id
```

Keying convention: `Ontology.flink_metadata` is keyed by entity id. `FlinkSqlExtractor` (Task 4) emits its own entities with stable ids (`flink:<table>` for tables, `flink:<table>.<column>` for columns; `Entity.source` gains `"flink"`) and keys its `FlinkMetadata` by those ids. `OntologyBuilder` (Task 6) merges entities of all sources by name (case-insensitive) and remaps ids in relationships and Flink metadata to the surviving entity's id.

- [x] **Step 2: Write test for model instantiation**

```python
def test_entity_creation():
    e = Entity(id="1", name="orders", type="EntityType", description="...", source="dbt")
    assert e.name == "orders"
    assert e.type == "EntityType"
```

- [x] **Step 3: Run test**

Run: `uv run pytest tests/test_ontology.py::test_entity_creation -v`
Expected: PASS

- [x] **Step 4: Commit**

```bash
git add src/streamhouse_ontology/ontology/models.py tests/test_ontology.py
git commit -m "feat: define Ossie ontology dataclasses with Flink extensions"
```

---

### Task 3: dbt Extractor

Status: done (commit 82352c8).

**Files:**
- Create: `src/streamhouse_ontology/extractors/base.py`
- Create: `src/streamhouse_ontology/extractors/dbt_extractor.py`
- Create: `tests/test_extractors.py`

**Interfaces:**
- Consumes: `Entity`, `Relationship` dataclasses
- Produces: `DbtExtractor.extract(dbt_project_path: str) -> (entities: list[Entity], relationships: list[Relationship])`

**Steps:**

- [x] **Step 1: Write ExtractorBase abstract class**

```python
from abc import ABC, abstractmethod

class ExtractorBase(ABC):
    @abstractmethod
    def extract(self) -> tuple[list[Entity], list[Relationship]]:
        """Return (entities, relationships) extracted from source."""
        pass
```

- [x] **Step 2: Write test for dbt extractor**

```python
def test_dbt_extractor_parses_models(tmp_path):
    # Create a minimal dbt_project.yml and a model .yml file
    dbt_dir = tmp_path / "dbt_project"
    dbt_dir.mkdir()
    
    (dbt_dir / "dbt_project.yml").write_text("name: test_project\nversion: 1.0.0")
    
    models_dir = dbt_dir / "models"
    models_dir.mkdir()
    (models_dir / "schema.yml").write_text("""
version: 2
models:
  - name: customers
    description: Customer dimension
    columns:
      - name: customer_id
        description: Primary key
      - name: email
        description: Customer email
""")
    
    extractor = DbtExtractor(str(dbt_dir))
    entities, relationships = extractor.extract()
    
    # Verify customers entity was extracted
    assert any(e.name == "customers" for e in entities)
    # Verify columns are fields
    assert any(r.type == "has_field" and r.target_entity_id == "customer_id" for r in relationships)
```

- [x] **Step 3: Implement DbtExtractor.extract()**

Parse `dbt_project.yml` to get project root. Walk `models/` for `*.yml` files. Parse YAML to extract:
- For each model: create `Entity(type="EntityType", source="dbt")`
- For each column: create `Entity(type="ValueType", source="dbt")` and `Relationship(type="has_field", source=model, target=column)`
- Skip models/columns with missing descriptions (log warning)

- [x] **Step 4: Run test**

Run: `uv run pytest tests/test_extractors.py::test_dbt_extractor_parses_models -v`
Expected: PASS

- [x] **Step 5: Commit**

```bash
git add src/streamhouse_ontology/extractors/ tests/test_extractors.py
git commit -m "feat: implement dbt extractor for entities and relationships"
```

---

### Task 4: Flink SQL Extractor

Status: done (commit edf0893).

**Files:**
- Modify: `src/streamhouse_ontology/extractors/flink_sql_extractor.py`
- Modify: `tests/test_extractors.py`

**Interfaces:**
- Consumes: `Entity`, `Relationship`, `FlinkMetadata` dataclasses; Flink SQL DDL/DML text
- Produces: `FlinkSqlExtractor.extract(sql_text: str, dbt_entities: list[Entity]) -> (relationships: list[Relationship], flink_metadata: dict[str, FlinkMetadata])`
  - Revised after review: also produces entities (tables and DDL columns, ids `flink:<table>[.<column>]`); relationship endpoints and metadata keys are those ids, and the builder remaps them (see Task 2). Signature is `extract(sql_text) -> (entities, relationships, flink_metadata)`; the `dbt_entities` argument is dropped.

**Steps:**

- [x] **Step 1: Write test for Flink SQL extractor**

```python
def test_flink_sql_extractor_finds_joins():
    sql = """
    CREATE TABLE orders (
        order_id INT PRIMARY KEY,
        customer_id INT,
        order_time TIMESTAMP(3),
        WATERMARK FOR order_time AS order_time - INTERVAL '5' SECOND
    ) WITH ('topic' = 'orders');
    
    CREATE TABLE order_summary AS
    SELECT o.order_id, c.email
    FROM orders o
    JOIN customers c ON o.customer_id = c.customer_id;
    """
    
    extractor = FlinkSqlExtractor()
    relationships, flink_meta = extractor.extract(sql, existing_entities=[...])
    
    # Verify join relationship detected
    assert any(r.type == "joins_to" and r.target_entity_id == "customers" for r in relationships)
    # Verify event-time metadata captured
    assert flink_meta["orders"].event_time_column == "order_time"
    assert flink_meta["orders"].topic_name == "orders"
```

- [x] **Step 2: Implement FlinkSqlExtractor.extract()**

Use a simple SQL parser (sqlparse or sqlglot) to:
- For each CREATE TABLE: extract topic name from WITH clause, capture PRIMARY KEY
- For each CREATE TABLE ... AS SELECT: extract JOINs and infer join relationships between entities
- For each WATERMARK FOR: extract event-time column and watermark expression
- Match table names to existing dbt entities to build relationships

Note: Use sqlglot for AST parsing, which handles Flink dialect.

- [x] **Step 3: Run test**

Run: `uv run pytest tests/test_extractors.py::test_flink_sql_extractor_finds_joins -v`
Expected: PASS

- [x] **Step 4: Commit**

```bash
git add src/streamhouse_ontology/extractors/flink_sql_extractor.py tests/test_extractors.py
git commit -m "feat: implement Flink SQL extractor for joins, watermarks, and metadata"
```

---

### Task 5: Schema Registry Extractor

Status: done (commit 07f3117).

**Files:**
- Create: `src/streamhouse_ontology/extractors/schema_registry_extractor.py`
- Modify: `tests/test_extractors.py`

**Interfaces:**
- Consumes: `Entity`, `Relationship` dataclasses; Schema Registry REST API
- Produces: `SchemaRegistryExtractor(registry_url, api_key=None, api_secret=None).extract(subject: str) -> (entities: list[Entity], relationships: list[Relationship])`
  - Revised: ids `schema_registry:<subject>[.<field>|#<path>]` (nested records are their own entities), JSON Schema supported, each field edge carries `flink_type`; see notes.md.

**Steps:**

- [x] **Step 1: Write test for Schema Registry extractor (mocked API)**

```python
def test_schema_registry_extractor_parses_avro(mocker):
    mock_schema = {
        "type": "record",
        "name": "Order",
        "namespace": "com.example",
        "fields": [
            {"name": "order_id", "type": "long"},
            {"name": "customer_id", "type": "long"},
            {"name": "amount", "type": {"type": "bytes", "logicalType": "decimal"}}
        ]
    }
    
    mocker.patch("requests.get", return_value=mocker.Mock(json=lambda: {"schema": json.dumps(mock_schema)}))
    
    extractor = SchemaRegistryExtractor("http://localhost:8081")
    entities, relationships = extractor.extract("orders-value")
    
    # Verify Order entity extracted
    assert any(e.name == "Order" for e in entities)
    # Verify fields as ValueType entities
    assert any(e.name == "order_id" and e.type == "ValueType" for e in entities)
    # Verify logical types mapped (decimal → numeric)
```

- [x] **Step 2: Implement SchemaRegistryExtractor.extract()**

Call `GET /subjects/{subject}/versions/latest` to fetch schema JSON. Parse Avro record:
- Record name → `Entity(type="EntityType", source="schema_registry")`
- Each field → `Entity(type="ValueType")` and `Relationship(type="has_field")`
- Logical types (timestamp-millis, decimal) → store in relationship metadata

- [x] **Step 3: Run test**

Run: `uv run pytest tests/test_extractors.py::test_schema_registry_extractor_parses_avro -v`
Expected: PASS

- [x] **Step 4: Commit**

```bash
git add src/streamhouse_ontology/extractors/schema_registry_extractor.py tests/test_extractors.py
git commit -m "feat: implement Schema Registry extractor for Avro schemas"
```

---

### Task 6: Ontology Builder

Status: done (commit 1339316).

**Files:**
- Create: `src/streamhouse_ontology/ontology/builder.py`
- Modify: `tests/test_ontology.py`

**Interfaces:**
- Consumes: `Entity`, `Relationship`, `FlinkMetadata` from extractors
- Produces: `OntologyBuilder().merge(dbt_entities, dbt_relationships, flink_entities, flink_relationships, flink_metadata, schema_entities, schema_relationships) -> Ontology` (all keyword arguments, all optional), plus `.warnings` and `.merges` (what was dropped, flagged or merged)
  - Revised: merge rules are in the `builder.py` docstring (same-source entities never merge; Schema Registry records link through the topic; unknown-endpoint relationships and join cycles are dropped and reported); the test examples below predate the extractors' ids.

**Steps:**

- [x] **Step 1: Write test for ontology merger**

```python
def test_ontology_builder_merges_sources():
    dbt_entities = [Entity(id="dbt_1", name="orders", type="EntityType", source="dbt", ...)]
    dbt_rels = [Relationship(id="dbt_r1", source_entity_id="dbt_1", target_entity_id="dbt_2", type="has_field")]
    
    flink_rels = [Relationship(id="flink_r1", source_entity_id="orders", target_entity_id="customers", type="joins_to")]
    flink_meta = {"orders": FlinkMetadata(entity_id="orders", primary_key=["order_id"], topic_name="orders")}
    
    schema_entities = [Entity(id="schema_1", name="Order", type="EntityType", source="schema_registry")]
    
    builder = OntologyBuilder()
    ontology = builder.merge(
        dbt_entities=dbt_entities, dbt_relationships=dbt_rels,
        flink_relationships=flink_rels, flink_metadata=flink_meta,
        schema_entities=schema_entities, schema_relationships=[]
    )
    
    # Verify merged ontology contains entities from all sources
    assert len(ontology.entities) >= 2
    # Verify relationships merged
    assert len(ontology.relationships) >= 2
    # Verify Flink metadata attached
    assert "orders" in ontology.flink_metadata
```

- [x] **Step 2: Implement OntologyBuilder.merge()**

Deduplication strategy:
- Match entities by name (case-insensitive) across dbt, Flink, Schema Registry
- For duplicate names, keep single entity with merged metadata
- Merge relationships from all sources
- Attach Flink metadata to matched entities
- Validate no entity has conflicting information (e.g., different primary keys)

- [x] **Step 3: Run test**

Run: `uv run pytest tests/test_ontology.py::test_ontology_builder_merges_sources -v`
Expected: PASS

- [x] **Step 4: Commit**

```bash
git add src/streamhouse_ontology/ontology/builder.py tests/test_ontology.py
git commit -m "feat: implement ontology builder to merge sources and deduplicate"
```

---

### Task 7: PostgreSQL Storage Layer

Status: done (commit 99c92bd).

**Files:**
- Create: `src/streamhouse_ontology/storage/queries.py`
- Modify: `tests/test_storage.py`

**Interfaces:**
- Consumes: `Entity`, `Relationship`, `FlinkMetadata` dataclasses; `db.Connection`
- Produces: `StorageLayer.persist_ontology(ontology: Ontology)`, `StorageLayer.query_entity(name: str) -> Entity`, `StorageLayer.query_relationships(entity_id: str) -> list[Relationship]`
  - Revised: also `replace_ontology` (sync: upsert then delete what is missing, keeps enrichment of survivors), `query_entities`, `query_all_entities`, `query_all_relationships`, `query_flink_metadata`, `query_all_flink_metadata`, `load_ontology`; `persist_ontology` upserts by id in one transaction; `ontology_entities` gained an `iri` column.

**Steps:**

- [x] **Step 1: Write test for persisting ontology**

```python
def test_persist_and_query_ontology(db_conn):
    store = StorageLayer(db_conn)
    
    entities = [
        Entity(id="1", name="orders", type="EntityType", description="Orders", source="dbt"),
        Entity(id="2", name="order_id", type="ValueType", description="Order ID", source="dbt"),
    ]
    relationships = [
        Relationship(id="r1", source_entity_id="1", target_entity_id="2", type="has_field")
    ]
    flink_meta = {
        "1": FlinkMetadata(entity_id="1", primary_key=["order_id"], topic_name="orders")
    }
    ontology = Ontology(entities=entities, relationships=relationships, flink_metadata=flink_meta)
    
    store.persist_ontology(ontology)
    
    # Query back
    entity = store.query_entity("orders")
    assert entity.name == "orders"
    
    rels = store.query_relationships("1")
    assert len(rels) == 1
```

- [x] **Step 2: Implement StorageLayer**

Methods:
- `persist_ontology()` - INSERT entities, relationships, flink_metadata into DB
- `query_entity(name: str)` - SELECT from ontology_entities by name
- `query_relationships(entity_id: str)` - SELECT from ontology_relationships where source or target matches
- `delete_ontology()` - TRUNCATE all ontology tables (for testing)

- [x] **Step 3: Run test**

Run: `uv run pytest tests/test_storage.py::test_persist_and_query_ontology -v`
Expected: PASS

- [x] **Step 4: Commit**

```bash
git add src/streamhouse_ontology/storage/queries.py tests/test_storage.py
git commit -m "feat: implement storage layer for persisting and querying ontology"
```

---

### Task 8: Embedding Pipeline

Status: done (commit 033968a).

**Files:**
- Create: `src/streamhouse_ontology/embedding/pipeline.py`
- Modify: `tests/test_embedding.py`

**Interfaces:**
- Consumes: `Entity` dataclasses; `StorageLayer`
- Produces: `EmbeddingPipeline.embed_and_store(entities: list[Entity], storage: StorageLayer)`
  - Revised: also `EmbeddingPipeline.embed(query)` (query vectors for Task 9); `embed_and_store` skips entities whose text is unchanged and returns the number embedded; `StorageLayer` gained `upsert_embeddings`, `query_embedding`, `query_embedding_texts` and `query_similar_embeddings(vector, limit) -> list[(Entity, cosine_similarity)]` (entities, not names, because names repeat across tables).

**Steps:**

- [x] **Step 1: Write test for embedding generation**

```python
def test_embedding_pipeline_generates_embeddings(db_conn):
    entities = [
        Entity(id="1", name="orders", type="EntityType", description="Customer orders", source="dbt"),
        Entity(id="2", name="revenue", type="ValueType", description="Total revenue amount", source="dbt"),
    ]
    
    pipeline = EmbeddingPipeline(model="sentence-transformers/all-MiniLM-L6-v2")
    pipeline.embed_and_store(entities, StorageLayer(db_conn))
    
    # Query embeddings back
    result = db_conn.execute("SELECT embedding FROM ontology_embeddings WHERE entity_id = '1'").fetchone()
    assert result is not None
    embedding = result[0]  # pgvector returns as list
    assert len(embedding) == 384  # MiniLM-L6-v2 is 384-dimensional
```

- [x] **Step 2: Implement EmbeddingPipeline**

- Load sentence-transformer model
- For each entity, concatenate `name + " " + description` (or just `name` if no description)
- Generate embedding (384-dimensional for all-MiniLM-L6-v2)
- Store in ontology_embeddings with entity_id and embedding column

- [x] **Step 3: Run test**

Run: `uv run pytest tests/test_embedding.py::test_embedding_pipeline_generates_embeddings -v`
Expected: PASS

- [x] **Step 4: Commit**

```bash
git add src/streamhouse_ontology/embedding/pipeline.py tests/test_embedding.py
git commit -m "feat: implement embedding pipeline with pgvector storage"
```

---

### Task 9: Agent Tools

Status: done (commit 08ff638).

**Files:**
- Create: `src/streamhouse_ontology/agent/tools.py`
- Create: `src/streamhouse_ontology/agent/validator.py`
- Modify: `tests/test_agent_tools.py`

**Interfaces:**
- Consumes: `StorageLayer`, `EmbeddingPipeline`, Flink cluster access (optional)
- Produces:
  - `list_concepts() -> list[str]` - returns all entity names
  - `describe_concept(name: str) -> dict` - returns entity + relationships + flink_metadata
  - `find_join_path(table_a: str, table_b: str) -> dict` - returns join path or None
  - `search_semantic(query: str) -> list[str]` - pgvector semantic search, returns entity names
  - `get_table_ddl(entity_name: str) -> str` - reconstructs Flink CREATE TABLE DDL
  - `validate_flink_sql(sql: str) -> dict` - returns {"valid": bool, "errors": list}
  - Revised (see notes.md): all tools return JSON-serializable dicts/lists and answer `found: False` with `did_you_mean` instead of raising; `list_concepts(include_fields=False)` lists tables only; `find_join_path` returns hops with keys, `safe`, `problems` and a `from_clause` (none when a temporal join is unsafe); `search_semantic` returns hits with id, score and table; `get_table_ddl` returns `{found, ddl, warnings}`; `validate_flink_sql` returns `{valid, errors, warnings, checked}` and checks names, columns, joins and temporal-join safety against the ontology; cluster validation is an injectable `explain` hook, not the `FLINK_ENDPOINT` variable.

**Steps:**

- [x] **Step 1: Write tests for agent tools (mocked storage)**

```python
def test_list_concepts(mocker):
    mock_store = mocker.Mock()
    mock_store.query_all_entities.return_value = [
        Entity(id="1", name="orders", type="EntityType", source="dbt", description=""),
        Entity(id="2", name="customers", type="EntityType", source="dbt", description=""),
    ]
    
    tools = AgentTools(mock_store, mock_embedding=None)
    concepts = tools.list_concepts()
    assert concepts == ["orders", "customers"]

def test_describe_concept(mocker):
    mock_store = mocker.Mock()
    entity = Entity(id="1", name="orders", type="EntityType", source="dbt", description="Orders table")
    mock_store.query_entity.return_value = entity
    mock_store.query_relationships.return_value = [...]
    mock_flink_meta = FlinkMetadata(entity_id="1", primary_key=["order_id"], topic_name="orders")
    mock_store.query_flink_metadata.return_value = mock_flink_meta
    
    tools = AgentTools(mock_store, None)
    desc = tools.describe_concept("orders")
    assert desc["name"] == "orders"
    assert desc["primary_key"] == ["order_id"]

def test_search_semantic(mocker):
    mock_store = mocker.Mock()
    mock_embedding = mocker.Mock()
    mock_embedding.embed(query="revenue metrics").return_value = [...]  # 384-dim
    mock_store.query_similar_embeddings.return_value = [
        ("revenue", 0.95),
        ("total_amount", 0.87),
    ]
    
    tools = AgentTools(mock_store, mock_embedding)
    results = tools.search_semantic("revenue metrics")
    assert results == ["revenue", "total_amount"]
```

- [x] **Step 2: Implement AgentTools class**

Methods:
- `list_concepts()` - SELECT DISTINCT name FROM ontology_entities
- `describe_concept(name)` - SELECT entity, fetch relationships, fetch flink_metadata, return as dict
- `find_join_path(a, b)` - graph search through relationships to find join path (BFS)
- `search_semantic(query)` - embed query, pgvector cosine search on ontology_embeddings, return top-K entity names
- `get_table_ddl(entity)` - reconstruct CREATE TABLE from entity + flink_metadata + relationships

- [x] **Step 3: Implement Flink SQL validator**

```python
def validate_flink_sql(sql: str) -> dict:
    """
    Returns: {"valid": bool, "errors": list[str]}
    Strategy: Use sqlglot.parse(sql, dialect="flink") to validate syntax.
    If Flink cluster available (via env var), try dry-run; otherwise parse-only.
    """
```

Use sqlglot for syntax validation. If FLINK_ENDPOINT env var is set, attempt EXPLAIN on the cluster.

- [x] **Step 4: Run tests**

Run: `uv run pytest tests/test_agent_tools.py -v`
Expected: ALL PASS

- [x] **Step 5: Commit**

```bash
git add src/streamhouse_ontology/agent/tools.py src/streamhouse_ontology/agent/validator.py tests/test_agent_tools.py
git commit -m "feat: implement agent tools for ontology queries and validation"
```

---

### Task 10: CLI Commands

Status: done (commit aedf47f).

**Files:**
- Create: `src/streamhouse_ontology/cli/extract.py`
- Create: `src/streamhouse_ontology/cli/build.py`
- Create: `src/streamhouse_ontology/cli/validate.py`

**Interfaces:**
- Consumes: Extractors, OntologyBuilder, StorageLayer, EmbeddingPipeline
- Produces: Executable CLI commands (via entry points in pyproject.toml)
  - Revised: `streamhouse-extract` has typer subcommands `dbt`, `sql`, `schema` (earlier tasks); `streamhouse-build` takes `--dbt-path`, repeatable `--flink-sql` and `--schema-subject`, `--registry-url`, `--db-url` (or `$DATABASE_URL`), `--env-file`, `--replace`, `--no-embeddings`, `--dry-run`; `streamhouse-validate` takes `--golden-queries`, `--db-url`, `--strict`, `--json` and exits 1 when a query fails. The golden-query runner lives in `agent/golden.py`.

**Steps:**

- [x] **Step 1: Implement streamhouse-extract CLI**

```bash
streamhouse-extract --dbt-path /path/to/dbt --flink-sql /path/to/flink.sql --registry-url http://localhost:8081 --registry-subject orders-value
```

Loads extractors, calls extract() on each, prints summary.

- [x] **Step 2: Implement streamhouse-build CLI**

```bash
streamhouse-build --dbt-path /path/to/dbt --flink-sql /path/to/flink.sql --registry-url http://localhost:8081 --registry-subject orders-value --db-url postgresql://...
```

Runs all extractors, merges with OntologyBuilder, persists with StorageLayer, generates embeddings.

- [x] **Step 3: Implement streamhouse-validate CLI**

```bash
streamhouse-validate --golden-queries /path/to/golden.json --db-url postgresql://...
```

Loads golden query file, runs AgentTools.validate_flink_sql() on each, reports pass/fail.

- [x] **Step 4: Test CLI commands**

Run: `uv run streamhouse-build --help`
Expected: Shows help text with all options

- [x] **Step 5: Commit**

```bash
git add src/streamhouse_ontology/cli/
git commit -m "feat: implement CLI commands for extract, build, validate"
```

---

### Task 11: Agno Enrichment Workflow

Status: done (commit d8d5602). The full live test (all three agents) passes against a real model (oMLX, Ornith-1.5-9B-MLX-8bit).

**Files:**
- Created in the installable package instead of a root `workflows/` folder (which the wheel would not ship): `src/streamhouse_ontology/enrichment/{orchestrator,joins_agent,synonyms_agent,metrics_agent,llm,models,context}.py`; tests in `tests/test_enrichment.py`, `tests/test_llm.py`, `tests/test_enrichment_live.py` (opt-in)

**Interfaces:**
- Consumes: `Ontology`, `StorageLayer`, OpenAI-compatible LLM API
- Produces: `EnrichmentOrchestrator.draft_enrichments(ontology: Ontology) -> dict[str, list[Suggestion]]`
  - Revised: see notes.md. Agents are Agno `Agent`s (OpenAILike model, JSON mode) behind `StructuredLLM.ask(prompt, schema)`; orchestration is plain Python (the three calls are independent, so no Agno `Workflow`); agents take the `Ontology` and return `AgentResult(suggestions, warnings)`; every suggestion is validated against the ontology; `Suggestion.detail` holds the type-specific data and `entity_id` the stored entity.
  - `Suggestion` = `{type: "join"|"synonym"|"metric", source_entity, target/detail, reasoning, confidence}`

**Steps:**

- [x] **Step 1: Write EnrichmentOrchestrator scaffold**

```python
class EnrichmentOrchestrator:
    def __init__(self, lm_client, storage):
        self.lm_client = lm_client  # OpenAI-compatible, e.g., via ollama or Claude API
        self.storage = storage
    
    def draft_enrichments(self, ontology: Ontology) -> dict[str, list[Suggestion]]:
        """
        Returns: {
            "joins": [Suggestion(...)],
            "synonyms": [Suggestion(...)],
            "metrics": [Suggestion(...)]
        }
        """
```

- [x] **Step 2: Implement JoinsAgent**

```python
class JoinsAgent:
    def infer_joins(self, entities: list[Entity], relationships: list[Relationship]) -> list[Suggestion]:
        """
        Analyze entity names, fields, and existing relationships.
        Use LLM to suggest join paths (e.g., "orders.customer_id -> customers.customer_id").
        Return Suggestions with reasoning and confidence.
        """
```

Prompt template:
```
Given these entities and their fields:
{entities_list}

And these relationships:
{relationships_list}

Suggest join relationships that are likely based on naming conventions and field types.
Return JSON: [{"source_entity": "...", "target_entity": "...", "join_key": "...", "confidence": 0.9}]
```

- [x] **Step 3: Implement SynonymsAgent**

```python
class SynonymsAgent:
    def suggest_synonyms(self, entities: list[Entity]) -> list[Suggestion]:
        """
        For each entity/field, suggest business synonyms and enriched descriptions.
        Return Suggestions with original and suggested terms.
        """
```

Prompt template:
```
Given these data entities:
{entities_list}

Suggest business synonyms and enriched descriptions for each.
Return JSON: [{"entity": "...", "original_description": "...", "suggested_description": "...", "synonyms": [...]}]
```

- [x] **Step 4: Implement MetricsAgent**

```python
class MetricsAgent:
    def propose_metrics(self, entities: list[Entity]) -> list[Suggestion]:
        """
        Suggest derived metrics that can be computed from the ontology.
        Return Suggestions with metric name, definition, and SQL sketch.
        """
```

Prompt template:
```
Given these entities and fields:
{entities_list}

Propose business metrics that can be computed (e.g., revenue, order_count, churn_rate).
Return JSON: [{"metric_name": "...", "description": "...", "definition": "...", "entities": [...]}]
```

- [x] **Step 5: Integrate agents into orchestrator**

```python
def draft_enrichments(self, ontology: Ontology):
    return {
        "joins": JoinsAgent(self.lm_client).infer_joins(ontology.entities, ontology.relationships),
        "synonyms": SynonymsAgent(self.lm_client).suggest_synonyms(ontology.entities),
        "metrics": MetricsAgent(self.lm_client).propose_metrics(ontology.entities),
    }
```

- [x] **Step 6: Write test for orchestrator (mocked LLM)**

```python
def test_enrichment_orchestrator_drafts_suggestions(mocker):
    mock_client = mocker.Mock()
    mock_client.chat.completions.create.return_value.choices[0].message.content = json.dumps([...])
    
    orchestrator = EnrichmentOrchestrator(mock_client, None)
    suggestions = orchestrator.draft_enrichments(sample_ontology)
    
    assert "joins" in suggestions
    assert "synonyms" in suggestions
    assert "metrics" in suggestions
```

- [x] **Step 7: Run tests**

Run: `uv run pytest tests/test_enrichment.py -v` (write this test file)
Expected: PASS

- [x] **Step 8: Commit**

```bash
git add workflows/ tests/test_enrichment.py
git commit -m "feat: implement Agno enrichment workflow with multi-agent drafting"
```

---

### Task 12: Interactive Review CLI

Status: done (commit 552acd2).

**Files:**
- Create: `src/streamhouse_ontology/cli/enrich.py`
- Modify: `src/streamhouse_ontology/storage/queries.py` (add persist_enrichment method)

**Interfaces:**
- Consumes: `EnrichmentOrchestrator.draft_enrichments()`, `StorageLayer`
- Produces: Interactive CLI that loops through suggestions, collects approvals, persists to `enrichment_metadata` table
  - Revised: `InteractiveReviewer` is in `enrichment/review.py` (edits are validated against the ontology; Ctrl-D, Ctrl-C and `s` end the review keeping earlier approvals); `StorageLayer.persist_enrichments` / `query_enrichments` upsert on (entity, type, fingerprint), so re-approving never duplicates and approved suggestions are not shown again; `streamhouse-enrich` has `--only`, `--min-confidence`, `--dry-run`, `--json`, `--llm-url`, `--model`. Approving records the suggestion only; it does not change the ontology.

**Steps:**

- [x] **Step 1: Write test for review loop**

```python
def test_review_cli_accepts_and_rejects(mocker):
    suggestions = {
        "joins": [Suggestion(source="orders", target="customers", ...)],
        "synonyms": [Suggestion(entity="order_id", ...)],
    }
    
    # Mock stdin to simulate user pressing "y" then "n"
    mocker.patch("builtins.input", side_effect=["y", "n"])
    
    reviewer = InteractiveReviewer(storage)
    approved = reviewer.review_suggestions(suggestions)
    
    assert len(approved) == 1  # Only first suggestion approved
    assert approved[0].type == "join"
```

- [x] **Step 2: Implement InteractiveReviewer**

```python
class InteractiveReviewer:
    def review_suggestions(self, suggestions: dict[str, list[Suggestion]]) -> list[Suggestion]:
        """
        Loop through each suggestion, display it, ask user: (y)es / (n)o / (e)dit / (s)kip all
        Return only approved suggestions.
        """
        approved = []
        for category, sugg_list in suggestions.items():
            for sugg in sugg_list:
                self._display_suggestion(sugg)
                choice = input("Approve? [y/n/e/s]: ").strip().lower()
                if choice == "y":
                    approved.append(sugg)
                elif choice == "e":
                    sugg = self._edit_suggestion(sugg)  # Allow inline editing
                    approved.append(sugg)
                elif choice == "s":
                    break
        return approved
```

- [x] **Step 3: Implement streamhouse-enrich CLI command**

```bash
streamhouse-enrich --db-url postgresql://... --lm-endpoint http://localhost:8000
```

Workflow:
1. Load ontology from DB
2. Run EnrichmentOrchestrator.draft_enrichments()
3. Run InteractiveReviewer.review_suggestions()
4. Persist approved suggestions to enrichment_metadata table

- [x] **Step 4: Run test**

Run: `uv run pytest tests/test_cli.py::test_review_cli_accepts_and_rejects -v`
Expected: PASS

- [x] **Step 5: Commit**

```bash
git add src/streamhouse_ontology/cli/enrich.py tests/test_cli.py
git commit -m "feat: implement interactive enrichment review CLI"
```

---

### Task 13: Golden Query Test Harness

Status: done (commit 5c88bb6).

**Files:**
- Create: `tests/golden_queries.json` (30 queries), `tests/golden_negative_queries.json` (11 must-fail cases with the expected message), `tests/golden_ontology.sql` (the platform they run against), `tests/test_golden_queries.py`

**Interfaces:**
- Consumes: `AgentTools`, golden query file (JSON with Flink SQL and expected result)
- Produces: Test that validates agent can execute golden queries without errors
  - Revised: the golden file format, loader and runner (`agent/golden.py`, with `expected_columns` and `entity_references` checks) were built with Task 10; this task adds the 20-30 query file and the pytest harness on top of them.

**Steps:**

- [x] **Step 1: Create golden queries file**

Format:
```json
[
  {
    "id": "query_1",
    "description": "Total revenue by customer",
    "sql": "SELECT customer_id, SUM(amount) as revenue FROM orders GROUP BY customer_id",
    "expected_columns": ["customer_id", "revenue"],
    "entity_references": ["orders", "customers"]
  },
  {
    "id": "query_2",
    "description": "Join orders with customers",
    "sql": "SELECT o.order_id, c.email FROM orders o JOIN customers c ON o.customer_id = c.customer_id",
    "expected_columns": ["order_id", "email"],
    "entity_references": ["orders", "customers"]
  }
]
```

Create at least 20–30 golden queries covering:
- Simple selects, aggregations, window functions
- Joins, left joins
- Temporal joins (require event-time)
- Upsert tables

- [x] **Step 2: Write golden query test**

```python
def test_golden_queries_validate_without_errors(db_conn):
    store = StorageLayer(db_conn)
    tools = AgentTools(store, None)
    
    with open("tests/golden_queries.json") as f:
        golden_queries = json.load(f)
    
    for query_obj in golden_queries:
        sql = query_obj["sql"]
        result = tools.validate_flink_sql(sql)
        assert result["valid"], f"Query {query_obj['id']} failed: {result['errors']}"
```

- [x] **Step 3: Run test against streamhouse_c360_demo** (skipped: that project is not in this repository; `streamhouse-validate` runs the same file against any built ontology)

Before running full test, validate with actual streamhouse_c360_demo setup (optional, can be done manually):
```bash
# Setup streamhouse_c360_demo if available, populate sample data, run golden queries
```

- [x] **Step 4: Run test**

Run: `uv run pytest tests/test_golden_queries.py -v`
Expected: ALL PASS

- [x] **Step 5: Commit**

```bash
git add tests/golden_queries.json tests/test_golden_queries.py
git commit -m "test: add 20+ golden Flink SQL queries for validation"
```

---

### Task 14: Integration & Documentation

Status: done (commit eecd7a4).

**Files:**
- Modify: `README.md`
- Modify: `notes.md`
- Create: `docs/USAGE.md` (how to run the system end-to-end)

**Steps:**

- [x] **Step 1: Write README.md**

Include:
- Project goal and motivation
- Architecture diagram (from design doc)
- Quick start (install with uv, set up PostgreSQL, run streamhouse-build)
- Example usage of agent tools
- Validation results against golden queries

- [x] **Step 2: Update notes.md with research log**

Summarize what you learned during implementation:
- Key decisions (e.g., using sqlglot for Flink parsing)
- Challenges (e.g., embedding quality for rare entities)
- Future work (MCP server, multi-schema support)

- [x] **Step 3: Write USAGE.md**

Step-by-step walkthrough:
```bash
# 1. Setup
uv sync
export DATABASE_URL=postgresql://user:pass@localhost/ontology
# 2. Create dbt + Flink SQL artifacts in a test directory
# 3. Extract
streamhouse-extract --dbt-path ./dbt --flink-sql ./sql/orders_pipeline.sql ...
# 4. Build
streamhouse-build --db-url $DATABASE_URL ...
# 5. Enrich (interactive review)
streamhouse-enrich --db-url $DATABASE_URL ...
# 6. Validate
streamhouse-validate --golden-queries tests/golden_queries.json --db-url $DATABASE_URL
```

- [x] **Step 4: Commit**

```bash
git add README.md notes.md docs/USAGE.md
git commit -m "docs: add README, usage guide, and research notes"
```

---

### Task 15: Ossie Export

Status: done (commit 79bdfa5). Follow-up: the agent-written-SQL evaluation the design left open is in `query-assistant-demo/` (its README has the first results).

Added after review of `apache/ossie` (2026-11-18). The internal dataclasses (Task 2) stay as the working model; this task exports them to Ossie documents.

**Files:**
- Modify: `pyproject.toml` (add git dependency `apache-ossie @ git+https://github.com/apache/ossie#subdirectory=python`; not on PyPI, version 0.3.0.dev0, pin a commit)
- Create: `src/streamhouse_ontology/ontology/ossie_export.py`
- Create: `tests/test_ossie_export.py`

**Interfaces:**
- Consumes: `Ontology`; accepted rows of `enrichment_metadata` (metrics)
- Produces: `to_ossie_document(ontology: Ontology, metrics: list[dict] = ()) -> OssieDocument`

**Mapping:**
- `EntityType` entities with `has_field` edges become `OssieDataset` with `OssieField`s; `FlinkMetadata.primary_key` becomes `primary_key`, `topic_name` becomes `source`.
- `joins_to` / `references` edges become `OssieRelationship`.
- Approved metric suggestions become `OssieMetric`.
- Event time, watermark and changelog mode go into `nonportable_extensions`; an event-time field gets `dimension.is_time = true`.
- The ontology layer (EntityType/ValueType concepts) has no Pydantic classes upstream; validate against `ontology/ontology.json` with `jsonschema` if needed.

**Steps:** tests first (dataset/field mapping, relationship mapping, streaming extensions, document validates via `OssieDocument.from_ossie_yaml(doc.to_yaml())` round trip), then implement, then commit `feat: export ontology to Ossie documents`.

Built: `ontology/ossie_export.py` (`to_ossie_document(ontology, enrichments, name)`, `ossie_data_type`), `cli/export.py` (`streamhouse-export`), `tests/test_ossie_export.py`; the dependency is `apache-ossie @ git+https://github.com/apache/ossie@344259a#subdirectory=python` with `allow-direct-references`.

---

## Self-Review

**1. Spec Coverage:**
- ✅ Extract from dbt models (Task 3)
- ✅ Extract from Flink SQL (Task 4)
- ✅ Extract from Schema Registry (Task 5)
- ✅ Map to Ossie ontology (Tasks 2, 6)
- ✅ Store in PostgreSQL + pgvector (Tasks 1, 7, 8)
- ✅ LLM enrichment with human review (Tasks 11, 12)
- ✅ Agent tools (Task 9)
- ✅ Validate with golden queries (Task 13)

**2. Step Scan:**
All steps define exact interfaces, test names, and signatures. No "TBD" or vague implementation directions. ✅

**3. Type Consistency:**
- `Entity`, `Relationship`, `FlinkMetadata`, `Ontology` defined in Task 2, used throughout
- Extractor interface: `extract() -> (entities, relationships)` consistent in Tasks 3–5
- AgentTools methods named and typed consistently (Task 9)
- Storage queries match persisted schema (Task 7)
✅

**4. Review Focus:**
- **Empty dbt metadata:** Test added in Task 3 to skip/warn on missing descriptions
- **Circular joins:** Test in Task 6 to validate no cycles in merged ontology
- **Missing event-time:** Test in Task 9 to flag tables without event-time as unsafe
- **Null embeddings:** Test in Task 8 to handle description-less entities
- **Validation without cluster:** Test in Task 9 for parse-only fallback
✅

**5. Proportion:**
Plan is ~100 lines of tasks for a ~2000-line codebase (est.). Reasonable ratio. No code blocks that dictate implementation, only signatures and test assertions. ✅

---

Plan complete and ready for review.
