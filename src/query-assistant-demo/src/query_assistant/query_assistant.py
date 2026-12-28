"""QueryAssistant: an Agno agent that answers an English business question with one Flink SQL SELECT.

Three arms share the model, the instructions and the retry loop and differ only in what the model is given:
`none` (the question alone), `ddl` (the question plus the DDL of the domain tables) and `ontology` (the
question plus the ontology tools). After each answer the SQL is executed through `execute`; if that fails,
the error goes back to the model for up to `max_retries` more attempts, identically in every arm.
"""
import re
from collections.abc import Callable
from dataclasses import dataclass, field
from typing import Literal

from agno.agent import Agent
from agno.run.base import RunStatus

from query_assistant.snapshot import InfraError, SnapshotError
from streamhouse_ontology.agent.tools import AgentTools
from streamhouse_ontology.enrichment.llm import LLMConfig, LLMError, make_llm

Arm = Literal["none", "ddl", "ontology"]
ARMS = ("none", "ddl", "ontology")

BASE_INSTRUCTIONS = (
    "You write Apache Flink SQL for Confluent Cloud. Answer the question with exactly one SELECT statement "
    "in a ```sql fenced block and write nothing after it. The query runs as a snapshot (bounded) query. "
    "On Confluent Cloud the name of a table is the name of its Kafka topic; quote names that contain dots "
    "with backticks, for example `cdc.public.orders`. Use Flink SQL syntax and functions only, and never "
    "INSERT, CREATE or any other statement."
)
DDL_CONTEXT = "These are the tables you can query:\n\n{ddl}"
ONTOLOGY_CONTEXT = (
    "The tables, columns and relationships are described by an ontology that you can query with your tools. "
    "Look up what you need before writing SQL, and validate your query with the validation tool before answering."
)
TOOL_CALL_LIMIT = 15  # a small model can loop on tools; the answer is then taken as it stands

# Server replies that mean the model produced something unusable (as opposed to the endpoint being down).
_MODEL_FAULT_MARKERS = ("unrecoverable tool call",)

_THINK = re.compile(r"<think>.*?</think>", re.DOTALL)
_SQL_FENCE = re.compile(r"```[ \t]*sql[ \t]*\n(.*?)```", re.DOTALL | re.IGNORECASE)
_BARE_QUERY = re.compile(r"(?:\bSELECT\b|\bWITH\s+\w+\s+AS\s*\().*?(?:;|\Z)", re.DOTALL | re.IGNORECASE)


@dataclass
class Attempt:
    sql: str | None
    error: str | None


@dataclass
class AssistantResult:
    sql: str | None
    attempts: list[Attempt] = field(default_factory=list)


def extract_sql(text: str | None) -> str | None:
    """The SQL in a model answer: the first ```sql fence, else a bare SELECT/WITH query up to its semicolon.
    <think> blocks are ignored; None when the answer holds no SQL."""
    if not text:
        return None
    text = _THINK.sub("", text)
    fenced = _SQL_FENCE.search(text)
    if fenced:
        return fenced.group(1).strip() or None
    bare = _BARE_QUERY.search(text)
    return bare.group(0).rstrip(";").strip() if bare else None


def build_model(config: LLMConfig):
    """The Agno model for the configured OpenAI-compatible endpoint (same settings as the enrichment agents)."""
    return make_llm(config).model


def ddl_for_tables(runner, tables: list[str]) -> str:
    """The CREATE TABLE text of each table, as the cluster reports it, separated by blank lines."""
    return "\n\n".join(runner.table_ddl(table) for table in tables)


class _ModelFault(Exception):
    """The model answered with something the server could not use, such as a malformed tool call."""


class QueryAssistant:
    """Answers questions with one SELECT; `execute(sql)` runs it and raises SnapshotError when the SQL is wrong.

    An InfraError from `execute` is not the model's fault and propagates. `agent_factory` builds the Agno agent
    (a seam for tests).
    """

    def __init__(self, model, arm: Arm, execute: Callable[[str], None], tools: AgentTools | None = None,
                 schema_ddl: str = "", max_retries: int = 2, agent_factory=Agent):
        if arm not in ARMS:
            raise ValueError(f"unknown arm {arm!r}; expected one of {ARMS}")
        if arm == "ontology" and tools is None:
            raise ValueError("the ontology arm needs tools")
        self.arm, self.execute, self.max_retries = arm, execute, max_retries
        self.agent = agent_factory(
            model=model, tools=self._tools(tools) if arm == "ontology" else [],
            instructions=self._instructions(arm, schema_ddl), markdown=False, telemetry=False,
            tool_call_limit=TOOL_CALL_LIMIT)

    @staticmethod
    def _instructions(arm: Arm, schema_ddl: str) -> str:
        """The shared instructions plus what this arm is given: nothing, the DDL, or a pointer to the tools."""
        if arm == "ddl":
            return f"{BASE_INSTRUCTIONS}\n\n{DDL_CONTEXT.format(ddl=schema_ddl)}"
        if arm == "ontology":
            return f"{BASE_INSTRUCTIONS}\n\n{ONTOLOGY_CONTEXT}"
        return BASE_INSTRUCTIONS

    @staticmethod
    def _tools(tools: AgentTools) -> list:
        """The six agent tools, in the order the ontology documents them."""
        return [tools.list_concepts, tools.describe_concept, tools.find_join_path,
                tools.search_semantic, tools.get_table_ddl, tools.validate_flink_sql]

    def ask(self, question: str) -> AssistantResult:
        """Answer the question; each failed attempt is shown to the model with its error, up to max_retries."""
        attempts: list[Attempt] = []
        prompt = question
        for _ in range(self.max_retries + 1):
            try:
                sql = extract_sql(self._answer(prompt))
                error = self._execute(sql)
            except _ModelFault as fault:
                sql, error = None, str(fault)
            attempts.append(Attempt(sql=sql, error=error))
            if error is None:
                break
            prompt = self._retry_prompt(question, sql, error)
        return AssistantResult(sql=attempts[-1].sql, attempts=attempts)

    def _answer(self, prompt: str) -> str | None:
        """The model's text answer; a failed call is an LLMError (the endpoint is down, not the SQL wrong)."""
        try:
            response = self.agent.run(prompt)
        except Exception as exc:
            raise LLMError(f"LLM call failed: {exc}") from exc
        if response.status == RunStatus.error:  # Agno returns its error message as the "content"
            if any(marker in str(response.content) for marker in _MODEL_FAULT_MARKERS):
                raise _ModelFault("the model produced an unusable tool call; answer again, calling the tools correctly")
            raise LLMError(f"LLM call failed: {response.content}")
        return response.content if isinstance(response.content, str) else None

    def _execute(self, sql: str | None) -> str | None:
        """None when the SQL ran, else the error text to show the model."""
        if sql is None:
            return "the answer contained no SQL"
        try:
            self.execute(sql)
            return None
        except InfraError:
            raise
        except SnapshotError as exc:
            return str(exc)

    @staticmethod
    def _retry_prompt(question: str, sql: str | None, error: str) -> str:
        """The question again, with the failed query (if any) and what went wrong."""
        previous = f"Your previous query:\n```sql\n{sql}\n```\nfailed with this error:\n" if sql else "Your previous answer failed: "
        return (f"{question}\n\n{previous}{error}\n\n"
                "Fix it and answer again with exactly one SELECT statement in a ```sql block.")
