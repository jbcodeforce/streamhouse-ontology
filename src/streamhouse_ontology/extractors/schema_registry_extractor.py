"""Extract entities and has_field relationships from Confluent Schema Registry subjects (Avro, JSON Schema).

Ids encode the subject, so the builder can link a schema to its topic and Flink table by name:
`schema_registry:<subject>` for the record, `schema_registry:<subject>.<field>` for its fields,
`schema_registry:<subject>#<path>` for nested records (path = dotted field names). A field holding a
nested record gets a `references` edge to it.
"""
import json
import logging
from urllib.parse import quote

import requests

from streamhouse_ontology.extractors.schema_types import (
    SchemaRecord,
    parse_avro,
    parse_json_schema,
    parse_protobuf,
)
from streamhouse_ontology.ontology.models import Entity, Relationship

log = logging.getLogger(__name__)

SUBJECT_SUFFIXES = ("-value", "-key")  # TopicNameStrategy


class SchemaRegistryError(RuntimeError):
    """The registry could not be reached or returned something unusable for a subject."""


# Link a registry subject to its Kafka topic and Flink table by stripping the key/value suffix.
def subject_topic(subject: str) -> str:
    """The topic a TopicNameStrategy subject belongs to: `orders-value` -> `orders`."""
    for suffix in SUBJECT_SUFFIXES:
        if subject.endswith(suffix):
            return subject.removesuffix(suffix)
    return subject


class SchemaRegistryExtractor:
    # Capture the registry endpoint, optional basic-auth credentials and request timeout.
    def __init__(self, registry_url: str, api_key: str | None = None, api_secret: str | None = None,
                 timeout: float = 10):
        self.url = registry_url.rstrip("/")
        self.auth = (api_key, api_secret) if api_key and api_secret else None
        self.timeout = timeout

    # Turn a subject's latest schema into entities and edges, skipping unsupported or non-record schemas.
    def extract(self, subject: str) -> tuple[list[Entity], list[Relationship]]:
        """Entities and relationships for the latest schema version of one subject.

        Raises SchemaRegistryError if the registry fails; unsupported schema kinds (non-record
        schemas) are skipped with a warning and give empty results.
        """
        body = self._fetch(subject)
        schema_type = body.get("schemaType", "AVRO").upper()
        if schema_type not in ("AVRO", "JSON", "PROTOBUF"):
            log.warning("subject %s: %s schemas are not supported yet; skipping", subject, schema_type)
            return [], []

        raw_schema = body.get("schema")
        if not isinstance(raw_schema, str):
            raise SchemaRegistryError(f"subject '{subject}' has no parseable schema in the registry response")

        default_name = subject_topic(subject)
        if schema_type == "PROTOBUF":
            record = parse_protobuf(raw_schema, default_name)
        else:
            try:
                schema = json.loads(raw_schema)
            except (TypeError, ValueError) as exc:
                raise SchemaRegistryError(f"subject '{subject}' has no parseable schema in the registry response") from exc
            record = parse_avro(schema, default_name) if schema_type == "AVRO" else parse_json_schema(schema, default_name)

        if record is None:
            log.warning("subject %s: the %s schema is not a record/object; skipping", subject, schema_type)
            return [], []
        entities: list[Entity] = []
        relationships: list[Relationship] = []
        self._emit(record, f"schema_registry:{subject}", "", entities, relationships)
        return entities, relationships

    # Fetch the latest schema version, mapping every failure to a clear SchemaRegistryError.
    def _fetch(self, subject: str) -> dict:
        url = f"{self.url}/subjects/{quote(subject, safe='')}/versions/latest"
        try:
            response = requests.get(url, auth=self.auth, timeout=self.timeout)
            response.raise_for_status()
            body = response.json()
        except requests.HTTPError as exc:
            status = exc.response.status_code
            if status == 404:
                raise SchemaRegistryError(f"subject '{subject}' not found at {self.url}") from exc
            if status in (401, 403):
                raise SchemaRegistryError(
                    f"Schema Registry rejected the credentials (HTTP {status}) for subject '{subject}'") from exc
            raise SchemaRegistryError(f"Schema Registry returned HTTP {status} for subject '{subject}'") from exc
        except requests.RequestException as exc:
            raise SchemaRegistryError(f"cannot reach Schema Registry at {self.url} for subject '{subject}': {exc}") from exc
        except ValueError as exc:
            raise SchemaRegistryError(f"Schema Registry sent a non-JSON response for subject '{subject}'") from exc
        if not isinstance(body, dict):
            raise SchemaRegistryError(f"unexpected Schema Registry response for subject '{subject}'")
        return body

    # Emit a record, its fields and nested records with ids that encode the subject and field path.
    def _emit(self, record: SchemaRecord, record_id: str, path: str, entities: list, relationships: list) -> None:
        """Add a record, its fields and (recursively) the records nested in them."""
        record_iri = f"{record.namespace}.{record.name}" if record.namespace else record.name
        entities.append(Entity(id=record_id, name=record.name, type="EntityType",
                               description=record.description, source="schema_registry", iri=record_iri))
        subject_id = record_id.split("#", 1)[0]
        for f in record.fields:
            field_id = f"{record_id}.{f.name}"
            entities.append(Entity(id=field_id, name=f.name, type="ValueType",
                                   description=f.description, source="schema_registry",
                                   iri=f"{record_iri}.{f.name}"))
            relationships.append(Relationship(
                id=f"{record_id}->{f.name}", source_entity_id=record_id, target_entity_id=field_id, type="has_field",
                metadata={"data_type": f.data_type, "flink_type": f.flink_type, "nullable": f.nullable,
                          "logical_type": f.logical_type}))
            if f.nested is not None:
                nested_path = f"{path}.{f.name}" if path else f.name
                nested_id = f"{subject_id}#{nested_path}"
                relationships.append(Relationship(
                    id=f"{field_id}=>{nested_id}", source_entity_id=field_id, target_entity_id=nested_id,
                    type="references", metadata={"container": f.container}))
                self._emit(f.nested, nested_id, nested_path, entities, relationships)
