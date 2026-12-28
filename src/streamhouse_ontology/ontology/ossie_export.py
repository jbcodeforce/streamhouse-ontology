"""Export the ontology as an Apache Ossie document (the `apache-ossie` package validates the shape).

Mapping: a table with columns becomes a dataset (source = Kafka topic), its columns fields (the event-time
column is a time dimension), joins become relationships, and everything streaming-specific (changelog mode,
watermark, topic, temporal joins) goes into a `STREAMHOUSE` vendor extension. Approved enrichments add synonyms
(`ai_context`), better descriptions, metrics and joins.
"""
import re
from collections import defaultdict
from collections.abc import Sequence

from ossie.models import (
    OssieAIContextObject,
    OssieDataset,
    OssieDataType,
    OssieDimension,
    OssieDocument,
    OssieExpression,
    OssieField,
    OssieMetric,
    OssieNonportableExtension,
    OssieRelationship,
)

from streamhouse_ontology.enrichment.context import OntologyIndex
from streamhouse_ontology.enrichment.models import Suggestion
from streamhouse_ontology.ontology.models import Ontology

VENDOR = "STREAMHOUSE"
_INTEGERS = {"TINYINT", "SMALLINT", "INT", "INTEGER", "BIGINT"}
_FLOATS = {"FLOAT", "DOUBLE", "REAL"}
_STRINGS = {"STRING", "VARCHAR", "CHAR"}
_OPAQUE = ("ROW<", "ARRAY<", "MAP<", "MULTISET<", "BYTES", "BINARY", "VARBINARY", "RAW")


# Map Flink SQL types onto Ossie's logical types so exported fields carry usable datatypes.
def ossie_data_type(flink_type: str | None) -> OssieDataType | None:
    """The Ossie logical type of a Flink SQL type; None when the type is unknown."""
    if not flink_type:
        return None
    t = flink_type.upper().strip()
    if t.startswith(_OPAQUE):
        return OssieDataType.OPAQUE
    if "WITH LOCAL TIME ZONE" in t or "WITH TIME ZONE" in t or t.startswith("TIMESTAMP_LTZ"):
        return OssieDataType.DATE_TIME_TZ
    if t.startswith("TIMESTAMP"):
        return OssieDataType.DATE_TIME
    base = re.match(r"[A-Z_]+", t).group()
    if base in _INTEGERS:
        return OssieDataType.INTEGER
    if base in _FLOATS:
        return OssieDataType.FLOAT
    if base in ("DECIMAL", "NUMERIC", "DEC"):
        return OssieDataType.DECIMAL
    if base in _STRINGS:
        return OssieDataType.STRING
    return {"BOOLEAN": OssieDataType.BOOLEAN, "DATE": OssieDataType.DATE, "TIME": OssieDataType.TIME}.get(base, OssieDataType.OPAQUE)


# Quote column names only when needed so exported field expressions are valid SQL.
def _sql(name: str) -> str:
    return name if re.fullmatch(r"[A-Za-z_]\w*", name) else "`" + name.replace("`", "``") + "`"


# Wrap synonyms as Ossie AI context, de-duplicated, so agents can match business wording.
def _synonyms(names: Sequence[str]):
    return OssieAIContextObject(synonyms=tuple(dict.fromkeys(names))) if names else None


# Package streaming-specific facts under the STREAMHOUSE vendor extension that Ossie has no field for.
def _extension(**data) -> list[OssieNonportableExtension]:
    return [OssieNonportableExtension(vendor_name=VENDOR, data=data)]


# Publish the ontology and approved enrichments as an Ossie document other semantic-layer tools can read.
def to_ossie_document(ontology: Ontology, enrichments: Sequence[Suggestion] = (), name: str = "streamhouse") -> OssieDocument:
    """The ontology (tables with columns, joins, Flink metadata) plus approved enrichments as an OssieDocument."""
    index = OntologyIndex(ontology)
    synonyms: dict[str, list[str]] = defaultdict(list)
    descriptions: dict[str, str] = {}
    metrics: dict[str, list[OssieMetric]] = defaultdict(list)
    for s in enrichments:
        if s.type == "synonym":
            synonyms[s.entity_id] += s.detail.get("synonyms", [])
            if s.detail.get("description"):
                descriptions[s.entity_id] = s.detail["description"]
        elif s.type == "metric":
            d = s.detail
            metrics[s.entity_id].append(OssieMetric(name=d["name"], expression=OssieExpression(sql=d["definition"]),
                                                    description=d.get("description") or None))

    datasets, names = [], {}
    for table in index.with_columns():
        dataset_name = table.name
        while dataset_name in names.values():
            dataset_name += "_2"
        names[table.id] = dataset_name
        meta = ontology.flink_metadata.get(table.id)
        fields = [
            OssieField(
                name=c.name, expression=OssieExpression(sql=_sql(c.name)),
                dimension=OssieDimension(is_time=True) if meta and meta.event_time_column == c.name else None,
                description=descriptions.get(c.id, c.description) or None, datatype=ossie_data_type(c.type),
                ai_context=_synonyms(synonyms.get(c.id, [])))
            for c in table.columns
        ]
        datasets.append(OssieDataset(
            name=dataset_name, source=(meta.topic_name if meta and meta.topic_name else table.name),
            primary_key=table.primary_key or None, description=descriptions.get(table.id, table.description) or None,
            fields=fields, metrics=metrics.get(table.id) or None, ai_context=_synonyms(synonyms.get(table.id, [])),
            nonportable_extensions=_extension(
                topic=meta.topic_name if meta else None, changelog_mode=meta.changelog_mode if meta else None,
                event_time_column=meta.event_time_column if meta else None,
                watermark=meta.watermark_strategy if meta else None)))
    if not datasets:
        raise ValueError("no tables with columns to export")

    relationships, used = [], set()
    edges = [(r.source_entity_id, r.target_entity_id, r.metadata.get("keys", []),
              _extension(join_type=r.metadata.get("join_type"), temporal=bool(r.metadata.get("temporal"))))
             for r in ontology.relationships if r.type == "joins_to"]
    edges += [(s.entity_id, s.detail["target_id"], s.detail["keys"], _extension(source="approved enrichment"))
              for s in enrichments if s.type == "join"]
    for source, target, keys, extension in edges:
        if source not in names or target not in names or not keys:
            continue
        rel_name, n = f"{names[source]}_to_{names[target]}", 1
        while rel_name in used:
            n += 1
            rel_name = f"{names[source]}_to_{names[target]}_{n}"
        used.add(rel_name)
        relationships.append(OssieRelationship(
            name=rel_name, from_dataset=names[source], to=names[target],
            from_columns=[a for a, _ in keys], to_columns=[b for _, b in keys], nonportable_extensions=extension))
    return OssieDocument(name=name, datasets=datasets, relationships=relationships or None)
