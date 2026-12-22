# Streamhouse Ontology

A toolkit that builds, enriches, and serves an ontology of a streaming data platform so AI agents can generate valid streaming SQL.

## Language

**Ontology**:
A semantic knowledge graph representing a streaming platform's datasets, schemas, and relationships mapped to an open semantic standard.
_Avoid_: Semantic model, catalog graph, metadata graph

**Entity**:
A named node in the **Ontology** representing either a table-like dataset or an individual field.
_Avoid_: Concept, node, item

**EntityType**:
An **Entity** that represents a physical or logical table, dbt model, or schema subject.
_Avoid_: Table entity, model entity, dataset concept

**ValueType**:
An **Entity** that represents an individual column or schema field belonging to an **EntityType**.
_Avoid_: Field entity, column concept, attribute

**Relationship**:
A typed, directed connection between two **Entities** in the **Ontology**, such as field membership, lineage, or join paths.
_Avoid_: Edge, link, association

**Streaming Metadata**:
Operational stream attributes bound to an **EntityType**, including primary keys, event-time columns, watermark strategies, changelog modes, and backing topics.
_Avoid_: Flink metadata, stream config, streaming properties

**Extractor**:
A source-specific reader that extracts raw **Entities**, **Relationships**, and **Streaming Metadata** from a metadata provider.
_Avoid_: Parser, harvester, crawler

**Ontology Builder**:
A reconciliation engine that merges extracted **Entities** across sources, resolves identifier mappings, and eliminates cyclic relationships.
_Avoid_: Graph merger, ontology compiler, builder

**Enrichment**:
A proposed semantic addition to the **Ontology**, such as an inferred join, business synonym, or metric calculation.
_Avoid_: Annotation, draft suggestion, enhancement

**Review Session**:
A human-in-the-loop workflow where proposed **Enrichments** are approved, modified, or rejected before certification.
_Avoid_: Human review, curation session, approval loop

**Golden Query**:
A verified reference SQL statement evaluated against the **Ontology** to guarantee semantic completeness and prevent agent regression.
_Avoid_: Benchmark query, reference query, test query

**Agent Tools**:
A programmatic interface allowing language agents to query the **Ontology**, discover join paths, and validate streaming SQL statements.
_Avoid_: Agent API, toolset, helper tools

**Temporal Join**:
A streaming join between an append-only stream and a versioned **EntityType** evaluated as of the probe record's event time.
_Avoid_: Point-in-time join, time-travel join, versioned join

**Changelog Mode**:
The streaming mutation semantic of an **EntityType**, determining whether records are appended, upserted, or retracted.
_Avoid_: Table mode, stream mode, mutation type

**Ossie Export**:
A serialized representation of the stored **Ontology** and approved **Enrichments** conforming to the Apache Ossie specification.
_Avoid_: Semantic export, Ossie dump, specification export

## Relationships

- An **Extractor** produces raw **Entities**, **Relationships**, and **Streaming Metadata**
- The **Ontology Builder** merges outputs from multiple **Extractors** into an **Ontology**
- An **EntityType** contains multiple **ValueTypes** connected by **Relationships**
- **Streaming Metadata** is associated with an **EntityType** to govern valid **Temporal Joins** and **Changelog Modes**
- An **Enrichment** is drafted by an agent and certified through a **Review Session** into the **Ontology**
- **Agent Tools** inspect the **Ontology** to resolve concepts and validate queries against **Golden Queries**
- An **Ossie Export** serializes the **Ontology** and certified **Enrichments** into standard documents

## Flagged ambiguities

- "Concept" was previously used interchangeably for both **EntityType** and **ValueType**; resolved by standardizing on **Entity** as the generic node, and **EntityType** or **ValueType** for specific kinds.
- "Flink metadata" was used specifically for Flink-specific table properties; resolved into **Streaming Metadata** to encompass general streaming semantics (watermarks, changelog mode, primary keys) across the streaming platform.
