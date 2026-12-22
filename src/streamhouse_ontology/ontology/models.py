"""Ossie-style ontology dataclasses with Flink streaming extensions.

Values of the entity `type` field are "EntityType" (a table/record) and "ValueType"
(a column/field). Extractors may key FlinkMetadata by table name; OntologyBuilder
rewrites keys to entity ids (see the plan, Task 2 and Task 4).
"""
from dataclasses import dataclass, field
from typing import Literal

EntityKind = Literal["EntityType", "ValueType"]
EntitySource = Literal["dbt", "schema_registry", "flink"]
RelationshipType = Literal["has_field", "joins_to", "references", "is_a"]
ChangelogMode = Literal["append", "upsert", "retract"]


@dataclass
class Entity:
    """A concept in the ontology: a table-like EntityType or a field-like ValueType."""
    id: str
    name: str
    type: EntityKind
    description: str
    source: EntitySource
    iri: str | None = None  # Ossie IRI prefix


@dataclass
class Relationship:
    """A typed, directed edge between two entities."""
    id: str
    source_entity_id: str
    target_entity_id: str
    type: RelationshipType
    metadata: dict = field(default_factory=dict)  # arbitrary Ossie properties


ROWTIME = "$rowtime"  # Confluent Cloud's system column: the record timestamp, declared as a metadata column
DEFAULT_WATERMARK = "SOURCE_WATERMARK()"  # Confluent Cloud's default strategy, under 5 s of lateness


@dataclass
class FlinkMetadata:
    """Streaming semantics of a table. No event_time_column means unsafe for temporal joins."""
    entity_id: str
    primary_key: list[str]
    event_time_column: str | None = None
    watermark_strategy: str | None = None  # e.g. "order_time - INTERVAL '5' SECOND"
    changelog_mode: ChangelogMode = "append"
    topic_name: str | None = None
    table_name: str | None = None  # the table's name on the cluster, when it differs from the entity name


@dataclass
class Ontology:
    """The merged ontology; flink_metadata is keyed by entity id."""
    entities: list[Entity]
    relationships: list[Relationship]
    flink_metadata: dict[str, FlinkMetadata]
