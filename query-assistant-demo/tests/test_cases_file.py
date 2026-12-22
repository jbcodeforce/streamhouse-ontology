"""Opt-in (RUN_LIVE=1, c360 environment exported): the shipped cases are runnable and usable.

Fix cases.jsonl, never this test, when it fails: a case whose reference returns nothing, or that names a table
the ontology does not know, measures nothing.
"""
import os
from pathlib import Path

import pytest

from query_assistant.cases import load_cases
from query_assistant.ontology_db import open_ontology
from query_assistant.scoring import reference_result
from query_assistant.snapshot import SnapshotRunner, connect_from_env

ROOT = Path(__file__).resolve().parents[1]
FILES = ["cases.jsonl", "cases_heldout.jsonl"]

pytestmark = pytest.mark.skipif(os.environ.get("RUN_LIVE") != "1", reason="set RUN_LIVE=1 to query Confluent Cloud")


@pytest.fixture(scope="module", params=FILES)
def cases(request):
    return load_cases(ROOT / request.param)


def test_the_hero_question_is_in_the_main_file():
    hero = next(c for c in load_cases(ROOT / "cases.jsonl") if "hero" in c.tags)
    assert hero.id == "avg_tx_per_month" and "average number of transactions per month" in hero.question
    assert hero.compare == "scalar"


def test_there_are_8_to_15_cases_with_distinct_questions(cases):
    assert 8 <= len(cases) <= 15
    assert len({c.question for c in cases}) == len(cases)


def test_every_reference_runs_and_is_nonempty(cases):
    runner = SnapshotRunner(connect_from_env)
    for case in cases:
        assert reference_result(case, runner).rows, case.id


def test_every_expected_table_is_a_concept_of_the_ontology(cases):
    _, _, tools = open_ontology()
    concepts = set(tools.list_concepts())
    for case in cases:
        assert set(case.expect_tables) <= concepts, (case.id, set(case.expect_tables) - concepts)


def test_the_two_files_share_no_question_and_no_id():
    main, heldout = load_cases(ROOT / "cases.jsonl"), load_cases(ROOT / "cases_heldout.jsonl")
    assert not {c.question for c in main} & {c.question for c in heldout}
    assert not {c.id for c in main} & {c.id for c in heldout}


def test_the_held_out_file_has_questions_that_need_a_join():
    assert sum("join" in c.tags for c in load_cases(ROOT / "cases_heldout.jsonl")) >= 2
