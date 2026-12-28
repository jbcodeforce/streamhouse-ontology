"""Merge the dbt, Flink SQL and Schema Registry extractions into one Ontology.

Merge rules:
- Sources have a priority, dbt then Flink then Schema Registry. The first source to define an entity
  keeps its id, name and source; empty descriptions and iris are filled from later sources.
- Tables (top-level EntityTypes) merge across sources by lower-cased name. Two entities of the same
  source are never merged, so lineage between same-named dbt nodes survives. A Schema Registry record
  is first linked through its topic (subject -> topic, matched to Flink `topic_name`), then by record
  name, then by topic equal to a table name; record names rarely equal table names.
- Columns merge per merged table by lower-cased name. Nested Schema Registry records (ids containing
  `#`) and their fields are never merged: nested records of different fields can share a name.
- Relationships are remapped to the surviving ids. Those with an unknown endpoint (the store has
  foreign keys) and self-loops are dropped; duplicates collapse and combine their metadata (a join is a duplicate only if its key pairs and its
  temporal-ness match).
- A `joins_to` edge that closes a directed cycle is dropped and flagged, so agents never get a looping
  join path. Lineage (`references`) cycles are left alone.
- Flink metadata is rekeyed to the surviving entity id.

Everything dropped or doubtful is reported in `OntologyBuilder.warnings`; merge decisions in `merges`.
"""
import json
import logging
from dataclasses import replace

from streamhouse_ontology.extractors.schema_registry_extractor import SUBJECT_SUFFIXES, subject_topic
from streamhouse_ontology.ontology.graph import shortest_path
from streamhouse_ontology.ontology.models import (
    DEFAULT_WATERMARK,
    ROWTIME,
    Entity,
    FlinkMetadata,
    Ontology,
    Relationship,
)

log = logging.getLogger(__name__)

SCHEMA_REGISTRY = "schema_registry"
_SR_PREFIX = "schema_registry:"


class OntologyBuilder:
    # Start with empty warning and merge logs that each merge call fills in for the caller to report.
    def __init__(self) -> None:
        self.warnings: list[str] = []  # dropped or doubtful items of the last merge
        self.merges: list[str] = []  # entity merge decisions of the last merge

    # Combine the dbt, Flink and Schema Registry views into the single consistent ontology that gets stored.
    def merge(
        self,
        dbt_entities=(), dbt_relationships=(),
        flink_entities=(), flink_relationships=(), flink_metadata: dict[str, FlinkMetadata] | None = None,
        schema_entities=(), schema_relationships=(),
        dbt_metadata: dict[str, FlinkMetadata] | None = None,
        confluent_cloud_defaults: bool = False,
    ) -> Ontology:
        """Merge the three extractions (all optional) into one consistent Ontology.

        dbt_metadata: streaming semantics declared in dbt models; they win over the Flink DDL's, field by field.

        confluent_cloud_defaults: every table that declares no WATERMARK gets Confluent Cloud's implicit one
        (event time `$rowtime`, strategy SOURCE_WATERMARK()), explicit watermarks are kept; and a table with a
        topic but no declared name is named like its topic.
        """
        self.warnings, self.merges = [], []
        sources = (
            ("dbt", dbt_entities, dbt_relationships),
            ("flink", flink_entities, flink_relationships),
            (SCHEMA_REGISTRY, schema_entities, schema_relationships),
        )
        entities, remap = self._merge_entities(sources, flink_metadata or {})
        relationships = self._merge_relationships([(s, r) for s, _, rels in sources for r in rels], remap)
        relationships = self._drop_join_cycles(relationships)
        registry = self._remap_metadata(self._registry_metadata(schema_entities), remap, quiet=True)
        metadata = self._combine_metadata(
            self._remap_metadata(dbt_metadata or {}, remap),
            self._combine_metadata(self._remap_metadata(flink_metadata or {}, remap), registry))
        if confluent_cloud_defaults:
            metadata = self._with_confluent_cloud_defaults(entities, metadata)
        self._flag_unsafe_temporal_joins(entities, relationships, metadata)
        return Ontology(entities=entities, relationships=relationships, flink_metadata=metadata)

    # Record a dropped or doubtful item both for the build summary and for the log.
    def _warn(self, message: str) -> None:
        self.warnings.append(message)
        log.warning(message)

    # Record a merge decision so the result stays explainable after the fact.
    def _merged(self, message: str) -> None:
        self.merges.append(message)
        log.info(message)

    # --- entities -------------------------------------------------------------------------

    # Unify the same table or column seen by several sources into one entity with a stable id.
    def _merge_entities(self, sources, flink_metadata) -> tuple[list[Entity], dict[str, str]]:
        canonical: dict[str, Entity] = {}  # surviving id -> merged entity
        origins: dict[str, set[str]] = {}  # surviving id -> sources merged into it
        remap: dict[str, str] = {}  # original id -> surviving id
        tables: dict[str, list[str]] = {}  # lower-cased name -> surviving table ids
        columns: dict[tuple[str, str], str] = {}  # (surviving table id, lower-cased name) -> surviving column id
        topics: dict[str, str] = {}  # Kafka topic -> surviving table id, from Flink metadata
        parent_of = {r.target_entity_id: r.source_entity_id
                     for _, _, rels in sources for r in rels if r.type == "has_field"}

        # Register an entity as a new survivor, so later sources can merge into it.
        def add(entity: Entity, source: str) -> str:
            canonical[entity.id] = replace(entity)
            origins[entity.id] = {source}
            remap[entity.id] = entity.id
            return entity.id

        # Fold a duplicate into its survivor, keeping the first source's identity and filling gaps.
        def absorb(target_id: str, entity: Entity, source: str, reason: str) -> None:
            target = canonical[target_id]
            if not target.description and entity.description:
                target.description = entity.description
            if target.iri is None and entity.iri is not None:
                target.iri = entity.iri
            origins[target_id].add(source)
            remap[entity.id] = target_id
            self._merged(f"{entity.id} merged into {target_id} ({reason})")

        # Keep merges across sources only, so same-named nodes of one source stay separate.
        def free(candidates: list[str], source: str) -> list[str]:
            return [c for c in candidates if source not in origins[c]]

        for source, entities, _ in sources:
            for e in entities:
                if e.type != "EntityType":
                    continue
                if "#" in e.id:  # nested record: never merged
                    add(e, source)
                    continue
                target, reason = self._match_table(e, source, tables, topics, free)
                if target:
                    absorb(target, e, source, reason)
                else:
                    tables.setdefault(e.name.lower(), []).append(add(e, source))
            if source == "flink":
                for entity_id, m in flink_metadata.items():
                    if m.topic_name and entity_id in remap:
                        topics.setdefault(m.topic_name, remap[entity_id])

        for source, entities, _ in sources:
            for e in entities:
                if e.type == "EntityType":
                    continue
                table = remap.get(parent_of.get(e.id, ""))
                if table is None or "#" in table:  # no known parent, or a nested record's field
                    add(e, source)
                    continue
                existing = free([columns[(table, e.name.lower())]], source) if (table, e.name.lower()) in columns else []
                if existing:
                    absorb(existing[0], e, source, "same column of the same table")
                else:
                    columns.setdefault((table, e.name.lower()), add(e, source))

        ordered = list(dict.fromkeys(remap[e.id] for _, entities, _ in sources for e in entities))
        return [canonical[i] for i in ordered], remap

    # Decide which existing table a new one is the same as, preferring the Kafka topic link for registry records.
    def _match_table(self, e: Entity, source: str, tables, topics, free) -> tuple[str | None, str]:
        """The surviving table `e` should merge into, with the reason, or (None, "")."""
        if source == SCHEMA_REGISTRY and e.id.startswith(_SR_PREFIX):
            topic = subject_topic(e.id.removeprefix(_SR_PREFIX))
            by_topic = free([topics[topic]], source) if topic in topics else []
            if by_topic:
                return by_topic[0], f"topic '{topic}' of subject {e.id.removeprefix(_SR_PREFIX)}"
            by_name = free(tables.get(e.name.lower(), []), source)
            if by_name:
                return self._pick(e, by_name), "same name"
            by_topic_name = free(tables.get(topic.lower(), []), source)
            if by_topic_name:
                return self._pick(e, by_topic_name), f"topic '{topic}' equals the table name"
            return None, ""
        candidates = free(tables.get(e.name.lower(), []), source)
        return (self._pick(e, candidates), "same name") if candidates else (None, "")

    # Resolve an ambiguous table match deterministically and warn that a choice was made.
    def _pick(self, e: Entity, candidates: list[str]) -> str:
        if len(candidates) > 1:
            self._warn(f"{e.id} matches several entities {candidates}; merged into the first")
        return candidates[0]

    # --- relationships --------------------------------------------------------------------

    # Remap edges to surviving ids and drop broken or duplicate ones so the store's foreign keys hold.
    def _merge_relationships(self, tagged: list[tuple[str, Relationship]], remap: dict[str, str]) -> list[Relationship]:
        merged: dict[tuple, Relationship] = {}
        used_ids: set[str] = set()
        for _, r in tagged:
            missing = [i for i in (r.source_entity_id, r.target_entity_id) if i not in remap]
            if missing:
                self._warn(f"dropping relationship {r.id}: unknown entity {', '.join(missing)}")
                continue
            source, target = remap[r.source_entity_id], remap[r.target_entity_id]
            if source == target:
                continue
            join_identity = (json.dumps(r.metadata.get("keys")), bool(r.metadata.get("temporal"))) if r.type == "joins_to" else None
            key = (source, target, r.type, join_identity)
            if key in merged:
                existing = merged[key].metadata
                for k, v in r.metadata.items():
                    if existing.get(k) is None:
                        existing[k] = v
                continue
            rel_id, n = r.id, 2
            while rel_id in used_ids:
                rel_id, n = f"{r.id}~{n}", n + 1
            used_ids.add(rel_id)
            merged[key] = Relationship(id=rel_id, source_entity_id=source, target_entity_id=target,
                                       type=r.type, metadata=dict(r.metadata))
        return list(merged.values())

    # Keep join edges acyclic so agents never get a looping join path.
    def _drop_join_cycles(self, relationships: list[Relationship]) -> list[Relationship]:
        """Keep joins_to edges in order, dropping each one that would close a directed cycle."""
        adjacent: dict[str, list[str]] = {}
        kept = []
        for r in relationships:
            if r.type == "joins_to":
                path = shortest_path(adjacent, r.target_entity_id, r.source_entity_id)
                if path:
                    self._warn(f"join {r.source_entity_id} -> {r.target_entity_id} ({r.id}) closes a cycle "
                               f"({' -> '.join(path + [r.target_entity_id])}); dropped")
                    continue
                adjacent.setdefault(r.source_entity_id, []).append(r.target_entity_id)
            kept.append(r)
        return kept

    # --- Flink metadata -------------------------------------------------------------------

    # Derive each registry table's Kafka topic from its subject name so it can link to Flink tables.
    @staticmethod
    def _registry_metadata(entities) -> dict[str, FlinkMetadata]:
        """The topic of every top-level Schema Registry table: Confluent Cloud names a subject `<topic>-value`
        or `<topic>-key`, so everything before the suffix is the topic. Other subjects give no topic."""
        found: dict[str, FlinkMetadata] = {}
        for e in entities:
            subject = e.id.removeprefix(_SR_PREFIX)
            if (e.type == "EntityType" and e.id.startswith(_SR_PREFIX) and "#" not in e.id
                    and subject.endswith(SUBJECT_SUFFIXES)):
                found[e.id] = FlinkMetadata(entity_id=e.id, primary_key=[], topic_name=subject_topic(subject))
        return found

    # Re-key Flink metadata to the surviving entity ids and drop what points at nothing.
    def _remap_metadata(self, flink_metadata: dict[str, FlinkMetadata], remap: dict[str, str],
                        quiet: bool = False) -> dict[str, FlinkMetadata]:
        """Metadata keyed by the surviving entity ids; `quiet` keeps the first of duplicates without a warning."""
        result: dict[str, FlinkMetadata] = {}
        for entity_id, m in flink_metadata.items():
            target = remap.get(entity_id)
            if target is None:
                self._warn(f"dropping Flink metadata of unknown entity {entity_id}")
            elif target in result:
                if not quiet:
                    self._warn(f"Flink metadata of {entity_id} duplicates that of {target}; keeping the first")
            else:
                result[target] = replace(m, entity_id=target)
        return result

    # Let dbt's declared streaming semantics win and the Flink DDL fill what dbt leaves out.
    @staticmethod
    def _combine_metadata(dbt: dict[str, FlinkMetadata], flink: dict[str, FlinkMetadata]) -> dict[str, FlinkMetadata]:
        """One metadata per table, the dbt declaration first and the Flink DDL filling what it leaves out.
        `append` is the default, so a mode other than append from either side wins; the event time column and
        its watermark strategy are taken together."""
        result = dict(flink)
        for entity_id, d in dbt.items():
            f = flink.get(entity_id)
            if f is None:
                result[entity_id] = d
                continue
            declared = d if d.event_time_column else f
            result[entity_id] = FlinkMetadata(
                entity_id=entity_id, primary_key=d.primary_key or f.primary_key,
                event_time_column=declared.event_time_column, watermark_strategy=declared.watermark_strategy,
                changelog_mode=d.changelog_mode if d.changelog_mode != "append" else f.changelog_mode,
                topic_name=d.topic_name or f.topic_name, table_name=d.table_name or f.table_name)
        return result

    # Give tables without a declared watermark Confluent Cloud's implicit event time so they stay joinable.
    @staticmethod
    def _with_confluent_cloud_defaults(entities: list[Entity], metadata: dict[str, FlinkMetadata]) -> dict[str, FlinkMetadata]:
        """Metadata for every table, with event time and watermark filled in where none is declared."""
        result = dict(metadata)
        for entity in entities:
            if entity.type != "EntityType":
                continue
            current = result.get(entity.id) or FlinkMetadata(entity_id=entity.id, primary_key=[])
            if not current.event_time_column:
                current = replace(current, event_time_column=ROWTIME, watermark_strategy=DEFAULT_WATERMARK)
            if not current.table_name and current.topic_name:  # on Confluent Cloud a table is named like its topic
                current = replace(current, table_name=current.topic_name)
            result[entity.id] = current
        return result

    # Warn about temporal joins that would be wrong or fail on Flink for lack of event time or key.
    def _flag_unsafe_temporal_joins(self, entities, relationships, metadata) -> None:
        """Warn when a temporal join involves a table without event time, or a right side without a key."""
        names = {e.id: e.name for e in entities}
        for r in relationships:
            if r.type != "joins_to" or not r.metadata.get("temporal"):
                continue
            for side, entity_id in (("left", r.source_entity_id), ("right", r.target_entity_id)):
                m = metadata.get(entity_id)
                if m is None or not m.event_time_column:
                    self._warn(f"temporal join {names[r.source_entity_id]} -> {names[r.target_entity_id]} is unsafe: "
                               f"{side} table {names[entity_id]} has no event time")
            right = metadata.get(r.target_entity_id)
            if right is None or not right.primary_key:
                self._warn(f"temporal join {names[r.source_entity_id]} -> {names[r.target_entity_id]} is unsafe: "
                           f"right table {names[r.target_entity_id]} has no primary key")
