"""Opt-in, calls the real LLM and Confluent Cloud (export the c360 .env first; LLM_URL comes from a .env file):

    set -a; source ../../streamhouse_c360_demo/apps/backend/.env; set +a
    RUN_LIVE=1 LLM_MODEL=Ornith-1.5-9B-MLX-8bit LLM_DISABLE_THINKING=1 uv run pytest tests/test_query_assistant_live.py -s

Assertions are about shape (an answer with SQL was produced and executed), never about what the model writes.
"""
import os

import pytest

from query_assistant.ontology_db import cluster_tables, open_ontology
from query_assistant.query_assistant import QueryAssistant, build_model, ddl_for_tables
from query_assistant.snapshot import SnapshotRunner, connect_from_env
from streamhouse_ontology.cli.common import load_env
from streamhouse_ontology.enrichment.llm import config_from_env

pytestmark = pytest.mark.skipif(os.environ.get("RUN_LIVE") != "1", reason="set RUN_LIVE=1 to call the LLM and the cluster")


@pytest.fixture(scope="module")
def world():
    load_env(None)
    runner = SnapshotRunner(connect_from_env)
    _, ontology, tools = open_ontology()
    customer = runner.run("SELECT customer_id FROM dim_customers").rows[0][0]
    return {"runner": runner, "ontology": ontology, "tools": tools, "model": build_model(config_from_env()),
            "question": f"What is the average number of transactions per month for customer {customer}?"}


@pytest.mark.parametrize("arm", ["none", "ddl", "ontology"])
def test_each_arm_answers_the_hero_question_with_sql(world, arm):
    ddl = ddl_for_tables(world["runner"], cluster_tables(world["ontology"])) if arm == "ddl" else ""
    assistant = QueryAssistant(world["model"], arm, lambda sql: world["runner"].run(sql), tools=world["tools"],
                               schema_ddl=ddl)
    result = assistant.ask(world["question"])
    print(f"\n[{arm}] attempts={len(result.attempts)} errors={[a.error for a in result.attempts]}\n{result.sql}")
    assert result.sql and result.attempts
