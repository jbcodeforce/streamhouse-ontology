# PostgreSQL with pgvector for Relational Graph and Vector Storage

The ontology requires relational graph storage for entities, fields, and join edges alongside vector embeddings for concept semantic search. We decided to store both structured ontology tables and vector embeddings in a single PostgreSQL database using the pgvector extension (`src/streamhouse_ontology/storage/schema.sql:1`, `docker-compose.yaml:6`). This avoids dual-write consistency issues and operational complexity compared to running separate graph and vector databases (`src/streamhouse_ontology/storage/queries.py:12`).

## Considered Options

- **Dedicated Graph and Vector Stores (e.g. Neo4j + Qdrant)**: High operational overhead and synchronization lag between graph topology and vector indexes.
- **Embedded Document Store (SQLite + Chroma/FAISS)**: Limited concurrent access and lacks native relational foreign-key validation for complex ontology joins.
