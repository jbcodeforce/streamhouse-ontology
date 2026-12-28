"""The c360 ontology as the assistant sees it: stored in its own PostgreSQL database, opened as agent tools."""
import os

from streamhouse_ontology.agent.tools import AgentTools
from streamhouse_ontology.embedding.pipeline import EmbeddingPipeline
from streamhouse_ontology.ontology.layers import physical_name
from streamhouse_ontology.ontology.models import Ontology
from streamhouse_ontology.storage import db
from streamhouse_ontology.storage.queries import StorageLayer

DEFAULT_URL = "postgresql://ontology:ontology@localhost:5433/c360_ontology"


def open_ontology(url: str | None = None) -> tuple[StorageLayer, Ontology, AgentTools]:
    """Connect to the ontology database ($ONTOLOGY_DB_URL, else the local c360 one) and return the store, the
    whole ontology and the agent tools (with semantic search) built on it."""
    store = StorageLayer(db.connect_url(url or os.environ.get("ONTOLOGY_DB_URL") or DEFAULT_URL))
    return store, store.load_ontology(), AgentTools(store, EmbeddingPipeline())


def cluster_tables(ontology: Ontology) -> list[str]:
    """The sorted names the cluster knows the ontology's tables by (a dbt source's identifier, such as
    `cdc.public.transactions`, rather than the ontology's name for it)."""
    metadata = ontology.flink_metadata
    return sorted({physical_name(e, metadata.get(e.id)) for e in ontology.entities if e.type == "EntityType"})
