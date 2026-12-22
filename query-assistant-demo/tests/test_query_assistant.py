"""The assistant turns an English question into one SELECT; the three arms differ only in what the model is given."""
import pytest
from agno.run.base import RunStatus

from query_assistant.query_assistant import (
    BASE_INSTRUCTIONS, Attempt, AssistantResult, QueryAssistant, ddl_for_tables, extract_sql,
)
from query_assistant.snapshot import InfraError, SnapshotError, SnapshotResult, UnsafeSqlError
from streamhouse_ontology.agent.tools import AgentTools
from streamhouse_ontology.enrichment.llm import LLMError
from tests.fakes import FakeAgents, FakeExecute

QUESTION = "What is the average number of transactions per month for customer C1?"
SQL = "SELECT COUNT(*) FROM dim_transactions"
FENCED = f"Here you go:\n```sql\n{SQL}\n```\nHope it helps."
TOOL_NAMES = ["list_concepts", "describe_concept", "find_join_path", "search_semantic", "get_table_ddl", "validate_flink_sql"]


def assistant(arm, agents, execute=None, **kwargs):
    kwargs.setdefault("tools", AgentTools(store=None) if arm == "ontology" else None)
    return QueryAssistant(model=object(), arm=arm, execute=execute or FakeExecute(), agent_factory=agents, **kwargs)


# --- extract_sql -----------------------------------------------------------------------------------

def test_extract_sql_from_a_fence():
    assert extract_sql(FENCED) == SQL


def test_extract_sql_takes_the_first_sql_fence_and_ignores_other_fences():
    text = "```text\nnot sql\n```\n```SQL\nSELECT 1\n```\n```sql\nSELECT 2\n```"
    assert extract_sql(text) == "SELECT 1"


def test_extract_sql_from_a_bare_select_or_with_stops_at_the_semicolon():
    assert extract_sql("Sure. SELECT a FROM t WHERE b = 1; hope that works") == "SELECT a FROM t WHERE b = 1"
    assert extract_sql("WITH x AS (SELECT 1 AS a) SELECT a FROM x").startswith("WITH x AS")


def test_extract_sql_ignores_think_blocks_and_returns_none_without_sql():
    assert extract_sql("<think>maybe SELECT 9</think>no idea") is None
    assert extract_sql("") is None
    assert extract_sql(None) is None


# --- arms ------------------------------------------------------------------------------------------

def test_none_arm_has_no_tools_and_no_schema_in_the_prompt():
    agents = FakeAgents(FENCED)
    assistant("none", agents, schema_ddl="CREATE TABLE secret_table (a INT)").ask(QUESTION)
    built = agents.built[0]
    assert not built["tools"]
    assert "secret_table" not in built["instructions"] and "secret_table" not in agents.prompts[0]


def test_ddl_arm_prompt_contains_the_schema_ddl_and_no_tools():
    agents = FakeAgents(FENCED)
    assistant("ddl", agents, schema_ddl="CREATE TABLE dim_transactions (a INT)").ask(QUESTION)
    built = agents.built[0]
    assert not built["tools"]
    assert "CREATE TABLE dim_transactions (a INT)" in built["instructions"]


def test_ontology_arm_registers_the_six_agent_tools_and_no_schema():
    agents = FakeAgents(FENCED)
    assistant("ontology", agents, schema_ddl="CREATE TABLE should_not_appear (a INT)").ask(QUESTION)
    built = agents.built[0]
    assert [t.__name__ for t in built["tools"]] == TOOL_NAMES
    assert "should_not_appear" not in built["instructions"]


def test_ontology_arm_requires_tools():
    with pytest.raises(ValueError, match="tools"):
        QueryAssistant(model=object(), arm="ontology", execute=FakeExecute(), agent_factory=FakeAgents())


def test_unknown_arm_is_rejected():
    with pytest.raises(ValueError, match="arm"):
        QueryAssistant(model=object(), arm="magic", execute=FakeExecute(), agent_factory=FakeAgents())


@pytest.mark.parametrize("arm", ["none", "ddl", "ontology"])
def test_the_shared_instructions_are_identical_in_every_arm(arm):
    agents = FakeAgents(FENCED)
    assistant(arm, agents, schema_ddl="CREATE TABLE t (a INT)").ask(QUESTION)
    assert BASE_INSTRUCTIONS in agents.built[0]["instructions"]
    assert agents.built[0]["telemetry"] is False


def test_the_first_prompt_is_the_question_and_nothing_else():
    agents = FakeAgents(FENCED)
    assistant("none", agents).ask(QUESTION)
    assert agents.prompts == [QUESTION]


# --- retry loop ------------------------------------------------------------------------------------

def test_stops_at_the_first_success():
    agents, execute = FakeAgents(FENCED, "never used"), FakeExecute()
    result = assistant("none", agents, execute).ask(QUESTION)
    assert result == AssistantResult(sql=SQL, attempts=[Attempt(sql=SQL, error=None)])
    assert execute.sent == [SQL] and len(agents.prompts) == 1


def test_retry_feeds_back_the_previous_sql_and_the_execution_error():
    agents = FakeAgents("```sql\nSELECT nope FROM t\n```", FENCED)
    execute = FakeExecute(SnapshotError("Column 'nope' not found"))
    result = assistant("none", agents, execute).ask(QUESTION)
    assert result.sql == SQL and [a.error for a in result.attempts] == ["Column 'nope' not found", None]
    retry = agents.prompts[1]
    assert QUESTION in retry and "SELECT nope FROM t" in retry and "Column 'nope' not found" in retry


def test_stops_after_max_retries_and_returns_the_last_sql():
    agents = FakeAgents("```sql\nSELECT 1\n```", "```sql\nSELECT 2\n```", "```sql\nSELECT 3\n```", "never")
    execute = FakeExecute(SnapshotError("e1"), SnapshotError("e2"), SnapshotError("e3"))
    result = assistant("none", agents, execute, max_retries=2).ask(QUESTION)
    assert len(result.attempts) == 3 and result.sql == "SELECT 3" and result.attempts[-1].error == "e3"
    assert len(agents.prompts) == 3


def test_no_retries_when_max_retries_is_zero():
    agents, execute = FakeAgents("```sql\nSELECT 1\n```"), FakeExecute(SnapshotError("bad"))
    result = assistant("none", agents, execute, max_retries=0).ask(QUESTION)
    assert len(result.attempts) == 1 and result.sql == "SELECT 1"


def test_an_answer_without_sql_is_a_failed_attempt_and_is_retried():
    agents = FakeAgents("I cannot tell.", FENCED)
    result = assistant("none", agents).ask(QUESTION)
    assert result.attempts[0] == Attempt(sql=None, error="the answer contained no SQL")
    assert result.sql == SQL and "no SQL" in agents.prompts[1]


def test_all_attempts_without_sql_leave_sql_none():
    result = assistant("none", FakeAgents("a", "b", "c")).ask(QUESTION)
    assert result.sql is None and len(result.attempts) == 3


def test_the_guard_refusing_a_statement_is_fed_back_like_any_sql_error():
    agents = FakeAgents("```sql\nDROP TABLE t\n```", FENCED)
    execute = FakeExecute(UnsafeSqlError("only SELECT is allowed, got Drop"))
    result = assistant("none", agents, execute).ask(QUESTION)
    assert "only SELECT is allowed" in agents.prompts[1] and result.sql == SQL


def test_an_infrastructure_error_is_not_fed_back_to_the_model():
    agents = FakeAgents(FENCED, "never")
    with pytest.raises(InfraError):
        assistant("none", agents, FakeExecute(InfraError("ConnectError"))).ask(QUESTION)
    assert len(agents.prompts) == 1


def test_a_failing_model_call_raises_llm_error():
    agents = FakeAgents(FENCED)
    agents.status = RunStatus.error
    with pytest.raises(LLMError):
        assistant("none", agents).ask(QUESTION)
    with pytest.raises(LLMError, match="boom"):
        assistant("none", FakeAgents(RuntimeError("boom"))).ask(QUESTION)


# --- ddl_for_tables --------------------------------------------------------------------------------

def test_ddl_for_tables_joins_the_ddl_of_each_table_in_order():
    class Runner:
        def table_ddl(self, name):
            return f"CREATE TABLE `{name}` (a INT)"
    text = ddl_for_tables(Runner(), ["cdc.public.transactions", "dim_customers"])
    assert text == "CREATE TABLE `cdc.public.transactions` (a INT)\n\nCREATE TABLE `dim_customers` (a INT)"


# --- a malformed tool call is the model's failure, not an outage ---------------------------------------------

BAD_TOOL_CALL = "Model output contains an unrecoverable tool call. Previously delivered tool calls must not be executed again on retry."


def test_a_malformed_tool_call_is_a_failed_attempt_that_is_retried_not_an_llm_error():
    from types import SimpleNamespace

    class Agents(FakeAgents):
        def run(self, prompt):
            self.prompts.append(prompt)
            if len(self.prompts) == 1:
                return SimpleNamespace(content=BAD_TOOL_CALL, status=RunStatus.error)
            return SimpleNamespace(content=FENCED, status=RunStatus.completed)

    agents = Agents()
    result = assistant("ontology", agents).ask(QUESTION)
    assert result.sql == SQL
    assert result.attempts[0].sql is None and "tool call" in result.attempts[0].error
    assert "tool call" in agents.prompts[1]


def test_every_attempt_ending_in_a_malformed_tool_call_leaves_no_sql_and_raises_nothing():
    from types import SimpleNamespace

    class Agents(FakeAgents):
        def run(self, prompt):
            self.prompts.append(prompt)
            return SimpleNamespace(content=BAD_TOOL_CALL, status=RunStatus.error)

    result = assistant("ontology", Agents()).ask(QUESTION)
    assert result.sql is None and len(result.attempts) == 3
