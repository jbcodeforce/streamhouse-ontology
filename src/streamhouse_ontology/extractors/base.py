"""Common interface for ontology extractors."""
from abc import ABC, abstractmethod

from streamhouse_ontology.ontology.models import Entity, Relationship


class ExtractorBase(ABC):
    @abstractmethod
    def extract(self) -> tuple[list[Entity], list[Relationship]]:
        """Return (entities, relationships) extracted from the source."""
