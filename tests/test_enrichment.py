import json

import pytest

from streamhouse_ontology.enrichment.joins_agent import JoinsAgent
from streamhouse_ontology.enrichment.llm import LLMOutputError
from streamhouse_ontology.enrichment.metrics_agent import MetricsAgent
from streamhouse_ontology.enrichment.models import (
    JoinProposals,
    MetricProposals,
    Suggestion,
    SynonymProposals,
)
from streamhouse_ontology.enrichment.orchestrator import EnrichmentOrchestrator
from streamhouse_ontology.enrichment.synonyms_agent import SynonymsAgent
from streamhouse_ontology.extractors.flink_sql_extractor import FlinkSqlExtractor
from streamhouse_ontology.ontology.builder import OntologyBuilder
from tests.fakes import FakeLLM

SCRIPT = """
CREATE TABLE customers (customer_id INT, name STRING COMMENT 'Customer name', PRIMARY KEY (customer_id) NOT ENFORCED)
  COMMENT 'Customers';
CREATE TABLE orders (order_id INT, customer_id INT, amount DECIMAL(10, 2), ts TIMESTAMP(3),
  PRIMARY KEY (order_id) NOT ENFORCED) COMMENT 'Customer orders';
CREATE TABLE shipments (shipment_id INT, order_id INT, carrier STRING);
CREATE TABLE audit (log_id INT, message STRING);
INSERT INTO known SELECT o.order_id FROM orders o JOIN customers c ON o.customer_id = c.customer_id;
"""


@pytest.fixture(scope="module")
def ontology():
    entities, relationships, meta = FlinkSqlExtractor().extract(SCRIPT)
    return OntologyBuilder().merge(flink_entities=entities, flink_relationships=relationships, flink_metadata=meta)


def llm(**by_schema):
    return FakeLLM({JoinProposals: by_schema.get("joins", []), SynonymProposals: by_schema.get("synonyms", []),
                    MetricProposals: by_schema.get("metrics", [])})


def has(messages, *fragments):
    return any(all(f.lower() in m.lower() for f in fragments) for m in messages)


# --- joins --------------------------------------------------------------------------------

def join(source, source_column, target, target_column, confidence=0.9, reasoning="the names match"):
    return {"source_table": source, "target_table": target, "confidence": confidence, "reasoning": reasoning,
            "keys": [{"source_column": source_column, "target_column": target_column}]}


def infer(ontology, *proposals, **kwargs):
    fake = llm(joins=[{"joins": list(proposals)}])
    result = JoinsAgent(fake, **kwargs).infer_joins(ontology)
    return result, fake


def test_a_valid_join_becomes_a_suggestion_with_ids_keys_confidence_and_reasoning(ontology):
    result, _ = infer(ontology, join("shipments", "order_id", "orders", "order_id", 0.85, "shipments reference orders"))
    (s,) = result.suggestions
    assert (s.type, s.entity, s.entity_id) == ("join", "shipments", "flink:shipments")
    assert s.detail == {"target": "orders", "target_id": "flink:orders", "keys": [["order_id", "order_id"]]}
    assert (s.confidence, s.reasoning) == (0.85, "shipments reference orders")
    assert result.warnings == []
    json.dumps(s.to_dict())


def test_the_prompt_shows_tables_columns_types_descriptions_and_known_joins(ontology):
    _, fake = infer(ontology)
    (prompt,) = fake.prompts
    for expected in ("orders", "Customer orders", "customer_id INT", "amount DECIMAL(10, 2)", "shipments",
                     "orders.customer_id = customers.customer_id"):
        assert expected in prompt
    assert "- known" not in prompt  # a sink table without columns cannot be joined by key


def test_case_insensitive_names_are_resolved_to_the_ontology_spelling(ontology):
    result, _ = infer(ontology, join("SHIPMENTS", "ORDER_ID", "Orders", "Order_Id"))
    (s,) = result.suggestions
    assert (s.entity, s.detail["target"], s.detail["keys"]) == ("shipments", "orders", [["order_id", "order_id"]])


@pytest.mark.parametrize(
    "proposal,fragment",
    [
        (join("shipments", "order_id", "ghosts", "order_id"), "unknown table"),
        (join("ghosts", "order_id", "orders", "order_id"), "unknown table"),
        (join("shipments", "nope", "orders", "order_id"), "unknown column"),
        (join("shipments", "order_id", "orders", "nope"), "unknown column"),
        (join("orders", "order_id", "orders", "customer_id"), "itself"),
        ({"source_table": "shipments", "target_table": "orders", "keys": [], "confidence": 0.9}, "no key"),
    ],
)
def test_hallucinated_or_degenerate_joins_are_dropped_with_a_reason(ontology, proposal, fragment):
    result, _ = infer(ontology, proposal)
    assert result.suggestions == [] and has(result.warnings, fragment)


def test_joins_the_ontology_already_knows_are_dropped_in_either_direction_but_other_keys_are_kept(ontology):
    result, _ = infer(
        ontology,
        join("orders", "customer_id", "customers", "customer_id"),
        join("customers", "customer_id", "orders", "customer_id"),
        join("orders", "order_id", "customers", "customer_id"),
    )
    assert [s.detail["keys"] for s in result.suggestions] == [[["order_id", "customer_id"]]]
    assert len([w for w in result.warnings if "already known" in w]) == 2


def test_duplicates_in_either_direction_keep_the_most_confident(ontology):
    result, _ = infer(ontology, join("shipments", "order_id", "orders", "order_id", 0.4),
                      join("orders", "order_id", "shipments", "order_id", 0.9),
                      join("shipments", "order_id", "orders", "order_id", 0.6))
    (s,) = result.suggestions
    assert s.confidence == 0.9


def test_confidence_is_clamped_nan_is_dropped_and_a_minimum_can_be_set(ontology):
    result, _ = infer(ontology, join("shipments", "order_id", "orders", "order_id", 7),
                      join("shipments", "shipment_id", "orders", "order_id", float("nan")))
    assert [s.confidence for s in result.suggestions] == [1.0] and has(result.warnings, "confidence")

    result, _ = infer(ontology, join("shipments", "order_id", "orders", "order_id", 0.3), min_confidence=0.5)
    assert result.suggestions == [] and has(result.warnings, "below")


def test_a_join_that_would_close_a_cycle_is_flagged_and_dropped(ontology):
    # known: orders -> customers. shipments -> orders is fine; customers -> shipments would close a cycle.
    result, _ = infer(ontology, join("shipments", "order_id", "orders", "order_id"),
                      join("customers", "customer_id", "shipments", "shipment_id"))
    assert [(s.entity, s.detail["target"]) for s in result.suggestions] == [("shipments", "orders")]
    assert has(result.warnings, "cycle")


def test_a_failing_llm_call_gives_no_suggestions_and_a_warning(ontology):
    fake = llm(joins=[LLMOutputError("not json")])
    result = JoinsAgent(fake).infer_joins(ontology)
    assert result.suggestions == [] and has(result.warnings, "joins", "failed", "not json")


def test_nothing_is_asked_when_there_are_fewer_than_two_tables_with_columns(ontology):
    from streamhouse_ontology.ontology.models import Ontology

    only_one = Ontology([e for e in ontology.entities if e.id == "flink:audit" or e.id.startswith("flink:audit.")],
                        [r for r in ontology.relationships if "audit" in r.source_entity_id], {})
    fake = llm()
    assert JoinsAgent(fake).infer_joins(only_one).suggestions == [] and fake.prompts == []


def test_a_large_ontology_is_split_into_batches_and_says_so(ontology):
    # rendered sizes: customers 88, orders 122, shipments 67, audit 41 characters -> [customers, orders], [shipments, audit]
    fake = llm()
    result = JoinsAgent(fake, max_prompt_chars=220).infer_joins(ontology)
    assert len(fake.prompts) > 1
    assert has(result.warnings, "split", "batches")
    seen = " ".join(fake.prompts)
    assert all(t in seen for t in ("customers", "orders", "shipments", "audit"))


# --- synonyms -----------------------------------------------------------------------------

def table_answer(description="", synonyms=(), columns=(), confidence=0.8):
    return {"table": {"name": "?", "description": description, "synonyms": list(synonyms), "confidence": confidence},
            "columns": list(columns)}


def column(name, description="", synonyms=(), confidence=0.7):
    return {"name": name, "description": description, "synonyms": list(synonyms), "confidence": confidence}


def suggest(ontology, answers):
    fake = llm(synonyms=answers)
    return SynonymsAgent(fake).suggest_synonyms(ontology), fake


def test_one_prompt_per_table_with_columns_and_the_table_context(ontology):
    result, fake = suggest(ontology, [])
    assert len(fake.prompts) == 4  # customers, orders, shipments, audit; the column-less sink is skipped
    orders_prompt = next(p for p in fake.prompts if "Customer orders" in p)
    assert "order_id INT" in orders_prompt and "amount DECIMAL(10, 2)" in orders_prompt


def test_table_and_column_suggestions_carry_the_new_description_and_synonyms(ontology):
    # tables are asked in ontology order: customers, orders, shipments, audit; the second answer is orders'
    answers = [{}, table_answer("All customer orders placed", ["purchases"],
                                [column("amount", "Order total", ["total", "price"])])]
    result, _ = suggest(ontology, answers)
    table, amount = result.suggestions
    assert (table.entity, table.entity_id) == ("orders", "flink:orders")
    assert table.detail == {"table": None, "description": "All customer orders placed",
                            "original_description": "Customer orders", "synonyms": ["purchases"]}
    assert (amount.entity, amount.entity_id) == ("amount", "flink:orders.amount")
    assert amount.detail == {"table": "orders", "description": "Order total", "original_description": "",
                             "synonyms": ["total", "price"]}


def test_synonyms_are_cleaned_deduplicated_and_never_repeat_the_name(ontology):
    answers = [{}, table_answer("", [], [column("amount", "", [" Total ", "total", "amount", "", "Price"])])]
    result, _ = suggest(ontology, answers)
    (s,) = [s for s in result.suggestions if s.entity == "amount"]
    assert s.detail["synonyms"] == ["Total", "Price"]


def test_suggestions_that_add_nothing_or_name_unknown_columns_are_dropped(ontology):
    answers = [table_answer("Customers", [], [column("name", "Customer name", [])]),  # same descriptions, no synonyms
               table_answer("", [], [column("ghost", "x", ["y"])])]
    result, _ = suggest(ontology, answers)
    assert result.suggestions == []
    assert has(result.warnings, "unknown column", "ghost")


def test_a_failing_table_does_not_stop_the_others(ontology):
    answers = [LLMOutputError("garbled"), table_answer("", ["clients"])]
    result, fake = suggest(ontology, answers)
    assert has(result.warnings, "garbled")
    assert len(fake.prompts) == 4 and any(s.detail["synonyms"] == ["clients"] for s in result.suggestions)


# --- metrics ------------------------------------------------------------------------------

def metric(name="total_revenue", definition="SUM(amount)", dimensions=("customer_id",), confidence=0.8):
    return {"name": name, "description": "Revenue", "definition": definition, "dimensions": list(dimensions),
            "reasoning": "amounts add up", "confidence": confidence}


def propose(ontology, *per_table):
    fake = llm(metrics=[{"metrics": list(ms)} for ms in per_table])
    return MetricsAgent(fake).propose_metrics(ontology), fake


def test_a_valid_metric_becomes_a_suggestion_on_the_table_it_was_asked_about(ontology):
    result, fake = propose(ontology, [], [metric()])
    (s,) = result.suggestions
    assert (s.type, s.entity, s.entity_id) == ("metric", "orders", "flink:orders")
    assert s.detail == {"name": "total_revenue", "description": "Revenue", "definition": "SUM(amount)",
                        "dimensions": ["customer_id"]}
    assert len(fake.prompts) == 4 and result.warnings == []


@pytest.mark.parametrize(
    "bad,fragment",
    [
        (metric(definition="SUM(discount)"), "unknown column"),
        (metric(definition="SUM(amount"), "parse"),
        (metric(definition="amount * 2"), "aggregate"),
        (metric(definition="SUM(amount); DROP TABLE orders"), "parse"),
        (metric(definition="(SELECT MAX(amount) FROM orders)"), "aggregate"),
        (metric(name="  "), "name"),
        (metric(definition=""), "definition"),
    ],
)
def test_metrics_with_bad_sql_hallucinated_columns_or_no_aggregate_are_dropped(ontology, bad, fragment):
    result, _ = propose(ontology, [], [bad])
    assert result.suggestions == [] and has(result.warnings, fragment)


def test_count_star_and_qualified_columns_are_valid(ontology):
    result, _ = propose(ontology, [], [metric("order_count", "COUNT(*)", []), metric("revenue", "SUM(orders.amount)", [])])
    assert [s.detail["name"] for s in result.suggestions] == ["order_count", "revenue"]


def test_unknown_dimensions_are_removed_but_the_metric_is_kept(ontology):
    result, _ = propose(ontology, [], [metric(dimensions=["customer_id", "planet"])])
    (s,) = result.suggestions
    assert s.detail["dimensions"] == ["customer_id"] and has(result.warnings, "planet")


def test_duplicate_metric_names_on_a_table_keep_the_most_confident(ontology):
    result, _ = propose(ontology, [], [metric(confidence=0.3), metric(confidence=0.9)])
    assert [s.confidence for s in result.suggestions] == [0.9]


def test_a_failing_table_does_not_stop_the_metrics_of_the_others(ontology):
    fake = llm(metrics=[LLMOutputError("garbled"), {"metrics": [metric()]}])
    result = MetricsAgent(fake).propose_metrics(ontology)
    assert has(result.warnings, "garbled") and len(result.suggestions) == 1


# --- orchestrator -------------------------------------------------------------------------

def test_draft_enrichments_returns_the_three_categories_most_confident_first(ontology):
    fake = llm(
        joins=[{"joins": [join("shipments", "order_id", "orders", "order_id", 0.5),
                          join("shipments", "shipment_id", "orders", "order_id", 0.9)]}],
        metrics=[{"metrics": []}, {"metrics": [metric("a", "COUNT(*)", [], 0.2), metric("b", "SUM(amount)", [], 0.7)]}],
    )  # tables are asked in order: customers, orders, ...
    orchestrator = EnrichmentOrchestrator(fake)
    drafts = orchestrator.draft_enrichments(ontology)

    assert set(drafts) == {"joins", "synonyms", "metrics"}
    assert [s.confidence for s in drafts["joins"]] == [0.9, 0.5]
    assert [s.detail["name"] for s in drafts["metrics"]] == ["b", "a"]
    assert all(isinstance(s, Suggestion) for group in drafts.values() for s in group)
    assert orchestrator.warnings == []


def test_one_failing_agent_does_not_stop_the_others_and_its_warnings_are_collected(ontology):
    fake = llm(joins=[LLMOutputError("bad json")], metrics=[{"metrics": []}, {"metrics": [metric()]}])  # orders is 2nd
    orchestrator = EnrichmentOrchestrator(fake)
    drafts = orchestrator.draft_enrichments(ontology)
    assert drafts["joins"] == [] and len(drafts["metrics"]) == 1
    assert has(orchestrator.warnings, "bad json")


def test_the_ontology_is_loaded_from_storage_when_not_given(ontology, mocker):
    storage = mocker.Mock()
    storage.load_ontology.return_value = ontology
    drafts = EnrichmentOrchestrator(llm(), storage).draft_enrichments()
    storage.load_ontology.assert_called_once()
    assert drafts == {"joins": [], "synonyms": [], "metrics": []}


def test_without_an_ontology_or_storage_there_is_nothing_to_enrich():
    with pytest.raises(ValueError, match="ontology"):
        EnrichmentOrchestrator(llm()).draft_enrichments()


def test_warnings_are_per_run(ontology):
    orchestrator = EnrichmentOrchestrator(llm(joins=[LLMOutputError("x")]))
    orchestrator.draft_enrichments(ontology)
    assert orchestrator.warnings
    orchestrator.draft_enrichments(ontology)
    assert orchestrator.warnings == []


def test_min_confidence_applies_to_every_category(ontology):
    fake = llm(joins=[{"joins": [join("shipments", "order_id", "orders", "order_id", 0.3)]}],
               metrics=[{"metrics": [metric(confidence=0.3)]}])
    drafts = EnrichmentOrchestrator(fake, min_confidence=0.5).draft_enrichments(ontology)
    assert drafts == {"joins": [], "synonyms": [], "metrics": []}


# --- fingerprints and category selection --------------------------------------------------

def test_fingerprints_identify_what_a_suggestion_says_not_how_it_is_worded():
    from streamhouse_ontology.enrichment.models import fingerprint

    def j(keys, target="t2"):
        return Suggestion("join", "a", "a", {"target": "b", "target_id": target, "keys": keys})

    assert fingerprint(j([["X", "y"], ["a", "b"]])) == fingerprint(j([["a", "B"], ["x", "Y"]]))  # order and case
    assert fingerprint(j([["x", "y"]])) != fingerprint(j([["x", "z"]]))
    assert fingerprint(j([["x", "y"]])) != fingerprint(j([["x", "y"]], target="t3"))
    metric = lambda name: Suggestion("metric", "t", "t", {"name": name})
    assert fingerprint(metric("Total")) == fingerprint(metric("total")) != fingerprint(metric("other"))
    assert fingerprint(Suggestion("synonym", "c", "c", {"synonyms": ["x"]})) == ""  # one per entity


def test_only_restricts_the_categories_that_are_asked(ontology):
    fake = llm()
    drafts = EnrichmentOrchestrator(fake).draft_enrichments(ontology, only={"metrics"})
    assert set(drafts) == {"metrics"}
    assert fake.prompts and all("Propose business metrics" in p for p in fake.prompts)


def test_an_unknown_category_is_rejected(ontology):
    with pytest.raises(ValueError, match="joins, synonyms, metrics"):
        EnrichmentOrchestrator(llm()).draft_enrichments(ontology, only={"jokes"})


# --- synonyms already approved for the same entity ------------------------------------------

def _syn(entity_id="t1", description=None, synonyms=()):
    from streamhouse_ontology.enrichment.models import Suggestion
    return Suggestion("synonym", "orders", entity_id,
                      {"table": None, "description": description, "original_description": "", "synonyms": list(synonyms)})


def test_approved_synonyms_and_descriptions_are_not_proposed_again():
    from streamhouse_ontology.enrichment.models import without_known_text
    approved = [_syn(description="Customer orders", synonyms=["purchases", "Sales"])]
    left = without_known_text(_syn(description="customer  orders", synonyms=["sales", "baskets"]), approved)
    assert left.detail["synonyms"] == ["baskets"] and left.detail["description"] is None
    assert without_known_text(_syn(description="Customer orders", synonyms=["PURCHASES"]), approved) is None
    other = _syn(entity_id="t2", synonyms=["purchases"])
    assert without_known_text(other, approved) is other  # another entity is unaffected


# --- Ctrl-C while drafting ----------------------------------------------------------------

def test_ctrl_c_while_drafting_keeps_what_was_drafted_and_skips_the_remaining_agents(ontology):
    fake = llm(synonyms=[table_answer("A better description"), KeyboardInterrupt()])
    orchestrator = EnrichmentOrchestrator(fake)
    drafts = orchestrator.draft_enrichments(ontology)
    assert len(drafts["synonyms"]) == 1  # the answer before the interruption is kept
    assert "metrics" not in drafts  # joins ran, synonyms were interrupted, metrics never started
    assert has(orchestrator.warnings, "synonyms", "interrupted")
