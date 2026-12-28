"""Persist and read the ontology in PostgreSQL."""
import json

import psycopg
from psycopg.types.json import Jsonb

from streamhouse_ontology.enrichment.models import Suggestion, fingerprint
from streamhouse_ontology.ontology.models import Entity, FlinkMetadata, Ontology, Relationship
from streamhouse_ontology.storage import db

_ENTITY_COLUMNS = "id, name, type, description, source, iri"
_RELATIONSHIP_COLUMNS = "id, source_entity_id, target_entity_id, type, metadata"
_FLINK_COLUMNS = "entity_id, primary_key, event_time_column, watermark_strategy, changelog_mode, topic_name, table_name"


# Hydrate an Entity dataclass from a database result row.
def _entity(row) -> Entity:
    return Entity(id=row[0], name=row[1], type=row[2], description=row[3], source=row[4], iri=row[5])


# Hydrate a Relationship dataclass from a database result row.
def _relationship(row) -> Relationship:
    return Relationship(id=row[0], source_entity_id=row[1], target_entity_id=row[2], type=row[3], metadata=row[4])


# Hydrate a FlinkMetadata dataclass from a database result row.
def _flink_metadata(row) -> FlinkMetadata:
    return FlinkMetadata(entity_id=row[0], primary_key=row[1], event_time_column=row[2],
                         watermark_strategy=row[3], changelog_mode=row[4], topic_name=row[5], table_name=row[6])


# Format a float sequence as a pgvector literal string without requiring a custom driver adapter.
def _vector_literal(vector) -> str:
    """pgvector text form, passed with a ::vector cast (no driver-side adapter needed)."""
    return "[" + ",".join(repr(float(x)) for x in vector) + "]"


class StorageLayer:
    """Reads and writes ontology entities, relationships, Flink metadata and embeddings.

    Enrichment suggestions are written through persist_enrichments by the review CLI.
    """

    # Bind the storage layer to an active PostgreSQL connection.
    def __init__(self, conn: psycopg.Connection):
        self.conn = conn

    # --- writing --------------------------------------------------------------------------

    # Atomically upsert ontology entities, relationships, and Flink metadata without deleting stale rows.
    def persist_ontology(self, ontology: Ontology) -> None:
        """Insert or update every entity, relationship and Flink metadata row, atomically.

        Re-running refreshes rows by id; rows that are no longer in the ontology are left alone
        (see replace_ontology). A foreign-key violation rolls everything back.
        """
        with self.conn.transaction(), self.conn.cursor() as cur:
            cur.executemany(
                f"INSERT INTO ontology_entities ({_ENTITY_COLUMNS}) VALUES (%s,%s,%s,%s,%s,%s) "
                "ON CONFLICT (id) DO UPDATE SET name = EXCLUDED.name, type = EXCLUDED.type, "
                "description = EXCLUDED.description, source = EXCLUDED.source, iri = EXCLUDED.iri",
                [(e.id, e.name, e.type, e.description, e.source, e.iri) for e in ontology.entities],
            )
            cur.executemany(
                f"INSERT INTO ontology_relationships ({_RELATIONSHIP_COLUMNS}) VALUES (%s,%s,%s,%s,%s) "
                "ON CONFLICT (id) DO UPDATE SET source_entity_id = EXCLUDED.source_entity_id, "
                "target_entity_id = EXCLUDED.target_entity_id, type = EXCLUDED.type, metadata = EXCLUDED.metadata",
                [(r.id, r.source_entity_id, r.target_entity_id, r.type, Jsonb(r.metadata))
                 for r in ontology.relationships],
            )
            cur.executemany(
                f"INSERT INTO flink_metadata ({_FLINK_COLUMNS}) VALUES (%s,%s,%s,%s,%s,%s,%s) "
                "ON CONFLICT (entity_id) DO UPDATE SET primary_key = EXCLUDED.primary_key, "
                "event_time_column = EXCLUDED.event_time_column, watermark_strategy = EXCLUDED.watermark_strategy, "
                "changelog_mode = EXCLUDED.changelog_mode, topic_name = EXCLUDED.topic_name, table_name = EXCLUDED.table_name",
                [(m.entity_id, m.primary_key, m.event_time_column, m.watermark_strategy, m.changelog_mode, m.topic_name,
                  m.table_name)
                 for m in ontology.flink_metadata.values()],
            )

    # Atomically sync the database to the current ontology while preserving surviving embeddings and enrichments.
    def replace_ontology(self, ontology: Ontology) -> None:
        """Make the stored ontology equal to `ontology`, atomically: upsert it, then delete what is missing.

        Unlike delete_ontology followed by persist_ontology, enrichment suggestions and embeddings of
        entities that survive are kept; those of removed entities go with them (cascade).
        """
        with self.conn.transaction():
            self.persist_ontology(ontology)
            db._execute(self.conn, "DELETE FROM ontology_relationships WHERE NOT (id = ANY(%s))",
                        ([r.id for r in ontology.relationships],))
            db._execute(self.conn, "DELETE FROM flink_metadata WHERE NOT (entity_id = ANY(%s))",
                        (list(ontology.flink_metadata),))
            db._execute(self.conn, "DELETE FROM ontology_entities WHERE NOT (id = ANY(%s))",
                        ([e.id for e in ontology.entities],))

    # Wipe all ontology, metadata, embedding, and enrichment tables for a clean reset.
    def delete_ontology(self) -> None:
        """Empty every ontology table, including embeddings and enrichment suggestions (human approvals too)."""
        db._execute(
            self.conn,
            "TRUNCATE enrichment_metadata, ontology_embeddings, flink_metadata, "
            "ontology_relationships, ontology_entities RESTART IDENTITY",
        )

    # --- reading --------------------------------------------------------------------------

    # Look up one entity by case-insensitive name, preferring table entities over column entities.
    def query_entity(self, name: str) -> Entity | None:
        """One entity by case-insensitive name, preferring an EntityType over a ValueType of the same name."""
        row = db._fetch_one(
            self.conn,
            f"SELECT {_ENTITY_COLUMNS} FROM ontology_entities WHERE lower(name) = lower(%s) "
            "ORDER BY (type <> 'EntityType'), id LIMIT 1",
            (name,),
        )
        return _entity(row) if row else None

    # Fetch all entities matching a case-insensitive name across tables and columns.
    def query_entities(self, name: str) -> list[Entity]:
        """Every entity with this case-insensitive name (columns share names across tables)."""
        rows = db._fetch_all(
            self.conn,
            f"SELECT {_ENTITY_COLUMNS} FROM ontology_entities WHERE lower(name) = lower(%s) ORDER BY id",
            (name,),
        )
        return [_entity(r) for r in rows]

    # Batch-load entities by their IDs into a lookup dictionary to avoid N+1 queries.
    def query_entities_by_ids(self, entity_ids: list[str]) -> dict[str, Entity]:
        """The stored entities among the given ids, keyed by id."""
        rows = db._fetch_all(
            self.conn, f"SELECT {_ENTITY_COLUMNS} FROM ontology_entities WHERE id = ANY(%s)", (entity_ids,)
        )
        return {r[0]: _entity(r) for r in rows}

    # List all stored entities, optionally filtered by type, in deterministic name order.
    def query_all_entities(self, entity_type: str | None = None) -> list[Entity]:
        """All entities (optionally one type) ordered by name, then id."""
        rows = db._fetch_all(
            self.conn,
            f"SELECT {_ENTITY_COLUMNS} FROM ontology_entities WHERE (%s::text IS NULL OR type = %s) "
            "ORDER BY lower(name), id",
            (entity_type, entity_type),
        )
        return [_entity(r) for r in rows]

    # Fetch all incoming and outgoing relationships for an entity in insertion order.
    def query_relationships(self, entity_id: str) -> list[Relationship]:
        """Relationships where the entity is the source or the target, in insertion order."""
        rows = db._fetch_all(
            self.conn,
            f"SELECT {_RELATIONSHIP_COLUMNS} FROM ontology_relationships "
            "WHERE source_entity_id = %s OR target_entity_id = %s ORDER BY seq",
            (entity_id, entity_id),
        )
        return [_relationship(r) for r in rows]

    # Load every stored relationship in insertion order for graph and ontology reconstruction.
    def query_all_relationships(self) -> list[Relationship]:
        rows = db._fetch_all(self.conn, f"SELECT {_RELATIONSHIP_COLUMNS} FROM ontology_relationships ORDER BY seq")
        return [_relationship(r) for r in rows]

    # Fetch Flink-specific metadata for a single table entity if present.
    def query_flink_metadata(self, entity_id: str) -> FlinkMetadata | None:
        row = db._fetch_one(self.conn, f"SELECT {_FLINK_COLUMNS} FROM flink_metadata WHERE entity_id = %s", (entity_id,))
        return _flink_metadata(row) if row else None

    # Load all Flink metadata keyed by entity ID for bulk table inspection and DDL generation.
    def query_all_flink_metadata(self) -> dict[str, FlinkMetadata]:
        rows = db._fetch_all(self.conn, f"SELECT {_FLINK_COLUMNS} FROM flink_metadata ORDER BY entity_id")
        return {r[0]: _flink_metadata(r) for r in rows}

    # Reconstruct the full in-memory Ontology object from PostgreSQL for validation and export.
    def load_ontology(self) -> Ontology:
        """The whole stored ontology (entities by name, relationships in insertion order)."""
        return Ontology(
            entities=self.query_all_entities(),
            relationships=self.query_all_relationships(),
            flink_metadata=self.query_all_flink_metadata(),
        )

    # --- embeddings -----------------------------------------------------------------------

    # Atomically store or update entity vectors and their source texts in pgvector.
    def upsert_embeddings(self, rows: list[tuple[str, list[float], str]]) -> None:
        """Insert or replace (entity_id, vector, embedded text) rows atomically; entities must exist."""
        with self.conn.transaction(), self.conn.cursor() as cur:
            cur.executemany(
                "INSERT INTO ontology_embeddings (entity_id, embedding, description_text) VALUES (%s, %s::vector, %s) "
                "ON CONFLICT (entity_id) DO UPDATE SET embedding = EXCLUDED.embedding, "
                "description_text = EXCLUDED.description_text",
                [(entity_id, _vector_literal(vector), text) for entity_id, vector, text in rows],
            )

    # Fetch previously embedded texts so the pipeline can skip unchanged entities.
    def query_embedding_texts(self, entity_ids: list[str]) -> dict[str, str]:
        """The text each given entity was embedded from, for those that have an embedding."""
        rows = db._fetch_all(
            self.conn,
            "SELECT entity_id, description_text FROM ontology_embeddings WHERE entity_id = ANY(%s)",
            (entity_ids,),
        )
        return dict(rows)

    # Retrieve the stored vector for a single entity as a list of floats.
    def query_embedding(self, entity_id: str) -> list[float] | None:
        row = db._fetch_one(
            self.conn, "SELECT embedding::text FROM ontology_embeddings WHERE entity_id = %s", (entity_id,)
        )
        return [float(x) for x in json.loads(row[0])] if row else None

    # Run pgvector cosine similarity search to return the closest entities for semantic search.
    def query_similar_embeddings(self, vector: list[float], limit: int = 5) -> list[tuple[Entity, float]]:
        """The `limit` entities closest to `vector` by cosine similarity (1.0 = same direction), best first."""
        literal = _vector_literal(vector)
        rows = db._fetch_all(
            self.conn,
            f"SELECT {_ENTITY_COLUMNS}, 1 - (embedding <=> %s::vector) AS score "
            "FROM ontology_embeddings JOIN ontology_entities ON id = entity_id "
            "ORDER BY embedding <=> %s::vector, id LIMIT %s",
            (literal, literal, limit),
        )
        return [(_entity(r[:6]), float(r[6])) for r in rows]

    # --- enrichment suggestions -----------------------------------------------------------

    # Atomically upsert reviewed enrichment suggestions keyed by entity, type, and fingerprint.
    def persist_enrichments(self, suggestions: list[Suggestion], approved: bool = True) -> None:
        """Store reviewed suggestions atomically, marked human-approved by default.

        A suggestion with the same entity, type and fingerprint as a stored one replaces it (so approving
        again, or after an edit, never duplicates). The entities must exist.
        """
        with self.conn.transaction(), self.conn.cursor() as cur:
            cur.executemany(
                "INSERT INTO enrichment_metadata (entity_id, suggestion_type, fingerprint, suggestion, human_approved, approved_at) "
                "VALUES (%s, %s, %s, %s, %s, CASE WHEN %s THEN now() END) "
                "ON CONFLICT (entity_id, suggestion_type, fingerprint) DO UPDATE SET suggestion = EXCLUDED.suggestion, "
                "human_approved = EXCLUDED.human_approved, approved_at = EXCLUDED.approved_at",
                [(s.entity_id, s.type, fingerprint(s), Jsonb(s.to_dict()), approved, approved) for s in suggestions],
            )

    # Load human-approved enrichment suggestions in creation order for ontology rebuilding.
    def query_enrichments(self) -> list[Suggestion]:
        """The approved suggestions stored for entities, oldest first."""
        rows = db._fetch_all(
            self.conn,
            "SELECT suggestion FROM enrichment_metadata WHERE entity_id IS NOT NULL AND human_approved ORDER BY id",
        )
        return [Suggestion(**row[0]) for row in rows]
