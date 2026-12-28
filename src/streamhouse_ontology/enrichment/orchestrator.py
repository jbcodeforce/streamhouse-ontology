"""
Run the three enrichment agents over an ontology and collect their suggestions for human review.
"""
from streamhouse_ontology.enrichment.joins_agent import JoinsAgent
from streamhouse_ontology.enrichment.llm import StructuredLLM
from streamhouse_ontology.enrichment.metrics_agent import MetricsAgent
from streamhouse_ontology.enrichment.models import AgentResult, Suggestion
from streamhouse_ontology.enrichment.synonyms_agent import SynonymsAgent
from streamhouse_ontology.ontology.models import Ontology
from streamhouse_ontology.storage.queries import StorageLayer


class EnrichmentOrchestrator:
    """Drafts joins, synonyms and metrics. Nothing is stored here: the suggestions go to a reviewer first.

    `warnings` lists, for the last run, what the agents dropped or could not do.
    """

    # Register the join, synonym and metric agents on one shared LLM.
    def __init__(self, llm: StructuredLLM, storage: StorageLayer | None = None, min_confidence: float = 0.0):
        self.storage = storage
        self.agents = {
            "joins": lambda ontology: JoinsAgent(llm, min_confidence).infer_joins(ontology),
            "synonyms": lambda ontology: SynonymsAgent(llm, min_confidence).suggest_synonyms(ontology),
            "metrics": lambda ontology: MetricsAgent(llm, min_confidence).propose_metrics(ontology),
        }
        self.warnings: list[str] = []

    # Run the chosen agents and collect their suggestions for review, without storing anything.
    def draft_enrichments(self, ontology: Ontology | None = None,
                          only: set[str] | None = None) -> dict[str, list[Suggestion]]:
        """{"joins": [...], "synonyms": [...], "metrics": [...]}, each most confident first.

        The ontology is loaded from storage when not given; `only` restricts the categories asked (and returned).
        An agent that fails outright does not stop the others.
        Ctrl-C stops the drafting: what was drafted so far is returned (the remaining agents do not run).
        """
        unknown = set(only or ()) - set(self.agents)
        if unknown:
            raise ValueError(f"unknown categories {sorted(unknown)}; choose from {', '.join(self.agents)}")
        if ontology is None:
            if self.storage is None:
                raise ValueError("an ontology, or a storage layer to load it from, is required")
            ontology = self.storage.load_ontology()
        self.warnings = []
        drafts: dict[str, list[Suggestion]] = {}
        for name, run in self.agents.items():
            if only and name not in only:
                continue
            try:
                result = run(ontology)
            except Exception as exc:  # an agent bug or an unexpected failure must not lose the other categories
                result = AgentResult(warnings=[f"{name}: failed: {exc}"])
            self.warnings += result.warnings
            drafts[name] = sorted(result.suggestions, key=lambda s: -s.confidence)
            if result.interrupted:  # Ctrl-C: skip the remaining agents, keep what was drafted
                break
        return drafts
