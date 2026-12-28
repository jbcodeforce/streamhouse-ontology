"""Common interface for ontology extractors."""
from abc import ABC, abstractmethod

from streamhouse_ontology.ontology.models import Entity, Relationship


class ExtractorBase(ABC):
    # Give every source (dbt, Flink SQL, registry) one entry point returning ontology entities and edges.
    @abstractmethod
    def extract(self) -> tuple[list[Entity], list[Relationship]]:
        """Return (entities, relationships) extracted from the source."""
