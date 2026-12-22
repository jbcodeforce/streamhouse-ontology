"""Calls a real LLM, so it only runs on request:

    RUN_LIVE_LLM=1 LLM_MODEL=<model> uv run pytest tests/test_enrichment_live.py -s

LLM_URL (and LLM_API_KEY if the endpoint needs one) come from the environment or from a .env file found from
the working directory upward. Assertions are about shape and validity, never about what the model says.
"""
import os

import pytest

from streamhouse_ontology.cli.common import load_env
from streamhouse_ontology.enrichment.llm import config_from_env, make_llm
from streamhouse_ontology.enrichment.models import JoinProposals
from streamhouse_ontology.enrichment.orchestrator import EnrichmentOrchestrator
from tests.fakes import build_ontology

pytestmark = pytest.mark.skipif(
    os.environ.get("RUN_LIVE_LLM") != "1", reason="set RUN_LIVE_LLM=1 (with LLM_MODEL, LLM_URL) to call a real LLM")


@pytest.fixture(scope="module")
def llm():
    load_env(None)
    return make_llm(config_from_env())


def test_the_model_answers_in_the_join_schema(llm):
    answer = llm.ask(
        "Tables: customers(customer_id INT, name STRING), orders(order_id INT, customer_id INT). "
        "Suggest a join. Answer with JSON: "
        '{"joins": [{"source_table": "...", "target_table": "...", '
        '"keys": [{"source_column": "...", "target_column": "..."}], "reasoning": "...", "confidence": 0.0}]}',
        JoinProposals)
    assert isinstance(answer, JoinProposals)


def test_the_orchestrator_over_a_real_model_returns_only_valid_suggestions(llm):
    ontology = build_ontology()
    orchestrator = EnrichmentOrchestrator(llm)
    drafts = orchestrator.draft_enrichments(ontology)

    entity_ids = {e.id for e in ontology.entities}
    for kind, suggestions in drafts.items():
        for s in suggestions:
            assert s.type == kind[:-1] if kind != "synonyms" else s.type == "synonym"
            assert s.entity_id in entity_ids and 0.0 <= s.confidence <= 1.0
        print(f"\n{kind}: {len(suggestions)} suggestions")
    for w in orchestrator.warnings:
        print("  warning:", w)
