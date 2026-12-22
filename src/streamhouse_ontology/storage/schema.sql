-- Ontology storage: entities, relationships, embeddings, Flink streaming metadata,
-- and human-reviewed enrichment suggestions. Idempotent: safe to run repeatedly.

CREATE EXTENSION IF NOT EXISTS vector;

CREATE TABLE IF NOT EXISTS ontology_entities (
    id          TEXT PRIMARY KEY,
    name        TEXT NOT NULL,
    type        TEXT NOT NULL CHECK (type IN ('EntityType', 'ValueType')),
    description TEXT NOT NULL DEFAULT '',
    source      TEXT NOT NULL CHECK (source IN ('dbt', 'schema_registry', 'flink')),
    created_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
    iri         TEXT
);
ALTER TABLE ontology_entities ADD COLUMN IF NOT EXISTS iri TEXT;  -- databases created before iri existed
CREATE INDEX IF NOT EXISTS idx_ontology_entities_name ON ontology_entities (lower(name));

CREATE TABLE IF NOT EXISTS ontology_relationships (
    id                TEXT PRIMARY KEY,
    source_entity_id  TEXT NOT NULL REFERENCES ontology_entities (id) ON DELETE CASCADE,
    target_entity_id  TEXT NOT NULL REFERENCES ontology_entities (id) ON DELETE CASCADE,
    type              TEXT NOT NULL CHECK (type IN ('has_field', 'joins_to', 'references', 'is_a')),
    metadata          JSONB NOT NULL DEFAULT '{}',
    created_at        TIMESTAMPTZ NOT NULL DEFAULT now(),
    seq               BIGSERIAL  -- insertion order, so a table's columns keep their declaration order
);
ALTER TABLE ontology_relationships ADD COLUMN IF NOT EXISTS seq BIGSERIAL;  -- databases created before seq existed
CREATE INDEX IF NOT EXISTS idx_ontology_relationships_source ON ontology_relationships (source_entity_id);
CREATE INDEX IF NOT EXISTS idx_ontology_relationships_target ON ontology_relationships (target_entity_id);

-- 384 dimensions: the model served at EMBEDDING_URL must produce them (bge-small-en-v1.5 does).
CREATE TABLE IF NOT EXISTS ontology_embeddings (
    entity_id        TEXT PRIMARY KEY REFERENCES ontology_entities (id) ON DELETE CASCADE,
    embedding        vector(384) NOT NULL,
    description_text TEXT NOT NULL DEFAULT ''
);

-- event_time_column NULL means the table is unsafe for temporal joins.
CREATE TABLE IF NOT EXISTS flink_metadata (
    entity_id          TEXT PRIMARY KEY REFERENCES ontology_entities (id) ON DELETE CASCADE,
    primary_key        TEXT[] NOT NULL DEFAULT '{}',
    event_time_column  TEXT,
    watermark_strategy TEXT,
    changelog_mode     TEXT NOT NULL DEFAULT 'append' CHECK (changelog_mode IN ('append', 'upsert', 'retract')),
    topic_name         TEXT,
    table_name         TEXT
);
ALTER TABLE flink_metadata ADD COLUMN IF NOT EXISTS table_name TEXT;

-- A suggestion targets either an entity or a relationship, never both or neither.
CREATE TABLE IF NOT EXISTS enrichment_metadata (
    id               BIGSERIAL PRIMARY KEY,
    entity_id        TEXT REFERENCES ontology_entities (id) ON DELETE CASCADE,
    relationship_id  TEXT REFERENCES ontology_relationships (id) ON DELETE CASCADE,
    suggestion_type  TEXT NOT NULL CHECK (suggestion_type IN ('join', 'synonym', 'metric')),
    suggestion       JSONB NOT NULL,
    human_approved   BOOLEAN NOT NULL DEFAULT FALSE,
    approved_at      TIMESTAMPTZ,
    created_at       TIMESTAMPTZ NOT NULL DEFAULT now(),
    CHECK ((entity_id IS NULL) <> (relationship_id IS NULL))
);

-- One row per (entity, type, fingerprint): approving the same suggestion again updates it.
ALTER TABLE enrichment_metadata ADD COLUMN IF NOT EXISTS fingerprint TEXT NOT NULL DEFAULT '';
CREATE UNIQUE INDEX IF NOT EXISTS idx_enrichment_unique ON enrichment_metadata (entity_id, suggestion_type, fingerprint);
