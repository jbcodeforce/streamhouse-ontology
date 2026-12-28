"""What the enrichment LLM is asked to answer with, and what the agents hand to the reviewer."""
import math
from dataclasses import asdict, dataclass, field
from typing import Literal

from typing import Annotated

from pydantic import BaseModel, BeforeValidator


# --- LLM answer schemas (all fields optional so a partial answer still validates) ----------

# Tolerate small models that put stray strings in a list, so one bad item does not reject the answer.
def _objects_only(values):
    """Small models sometimes put stray strings between the objects of a list; keep just the objects."""
    return [v for v in values if isinstance(v, dict) or isinstance(v, BaseModel)] if isinstance(values, list) else values


# Declare a list field of models that ignores non-object items in the LLM's answer.
def _list_of(model):
    return Annotated[list[model], BeforeValidator(_objects_only)]


class JoinKey(BaseModel):
    source_column: str = ""
    target_column: str = ""


class JoinProposal(BaseModel):
    source_table: str = ""
    target_table: str = ""
    keys: _list_of(JoinKey) = []
    reasoning: str = ""
    confidence: float = 0.5


class JoinProposals(BaseModel):
    joins: _list_of(JoinProposal) = []


class EntityText(BaseModel):
    name: str = ""
    description: str = ""
    synonyms: list[str] = []
    reasoning: str = ""
    confidence: float = 0.5


class SynonymProposals(BaseModel):
    table: EntityText | None = None
    columns: _list_of(EntityText) = []


class MetricProposal(BaseModel):
    name: str = ""
    description: str = ""
    definition: str = ""
    dimensions: list[str] = []
    reasoning: str = ""
    confidence: float = 0.5


class MetricProposals(BaseModel):
    metrics: _list_of(MetricProposal) = []


# --- what the agents produce ---------------------------------------------------------------

@dataclass
class Suggestion:
    """One proposed enrichment, ready for human review and for the enrichment_metadata table.

    type "join": entity = source table, detail {target, target_id, keys}.
    type "synonym": entity = table or column name, detail {table (None for a table), description,
    original_description, synonyms}.
    type "metric": entity = base table, detail {name, description, definition, dimensions}.
    """
    type: Literal["join", "synonym", "metric"]
    entity: str
    entity_id: str
    detail: dict
    reasoning: str = ""
    confidence: float = 0.5

    # Serialize a suggestion for storage and display.
    def to_dict(self) -> dict:
        return asdict(self)


# Identify a suggestion by what it is about, so repeated runs do not store the same one twice.
def fingerprint(s: "Suggestion") -> str:
    """What a suggestion is about, independent of wording; with the entity id and type it identifies one stored row.

    A join is its target and key pairs (order and case ignored), a metric its name, a synonym suggestion has none
    (one per entity).
    """
    if s.type == "join":
        keys = sorted((a.lower(), b.lower()) for a, b in s.detail["keys"])
        return f"{s.detail['target_id']}|" + ",".join(f"{a}={b}" for a, b in keys)
    if s.type == "metric":
        return s.detail["name"].lower()
    return ""


# Remove from a synonym suggestion what the entity already has approved, so a human is never asked twice.
def without_known_text(s: "Suggestion", approved: list["Suggestion"]) -> "Suggestion | None":
    """The synonym suggestion minus the synonyms and description already approved for the same entity (case and
    spacing ignored); None when nothing new is left. Other types, and entities with nothing approved, come back as is."""
    known = [a.detail for a in approved if a.type == "synonym" and a.entity_id == s.entity_id]
    if s.type != "synonym" or not known:
        return s
    norm = lambda text: " ".join(text.split()).lower()
    seen = {norm(x) for d in known for x in d.get("synonyms", [])}
    description = s.detail.get("description")
    if description and norm(description) in {norm(d["description"]) for d in known if d.get("description")}:
        description = None
    synonyms = [x for x in s.detail["synonyms"] if norm(x) not in seen]
    if not description and not synonyms:
        return None
    return Suggestion(s.type, s.entity, s.entity_id, {**s.detail, "description": description, "synonyms": synonyms},
                      s.reasoning, s.confidence)


@dataclass
class AgentResult:
    suggestions: list[Suggestion] = field(default_factory=list)
    warnings: list[str] = field(default_factory=list)  # what was dropped or failed, and why
    interrupted: bool = False  # Ctrl-C stopped the agent early; the suggestions are those gathered until then


# Make model-reported confidence safe to compare and sort, or reject it when it is not a number.
def clean_confidence(value: float) -> float | None:
    """Clamp a model-reported confidence into [0, 1]; None if it is not a usable number."""
    if value is None or math.isnan(value):
        return None
    return min(1.0, max(0.0, float(value)))
