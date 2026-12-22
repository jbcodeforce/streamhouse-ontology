"""Test doubles shared by the demo's tests."""
from query_assistant.cases import Case
from query_assistant.snapshot import SnapshotResult
from streamhouse_ontology.extractors.flink_sql_extractor import FlinkSqlExtractor
from streamhouse_ontology.ontology.builder import OntologyBuilder

ONTOLOGY_SQL = """
CREATE TABLE customers (customer_id STRING, name STRING, PRIMARY KEY (customer_id) NOT ENFORCED);
CREATE TABLE transactions (transaction_id STRING, customer_id STRING, amount DECIMAL(10, 2),
  status STRING, transacted_at TIMESTAMP_LTZ(3), PRIMARY KEY (transaction_id) NOT ENFORCED);
"""


def small_ontology():
    """A two-table ontology (customers, transactions) for scoring tests."""
    entities, relationships, metadata = FlinkSqlExtractor().extract(ONTOLOGY_SQL)
    return OntologyBuilder().merge(flink_entities=entities, flink_relationships=relationships,
                                   flink_metadata=metadata)


class FakeRunner:
    """Answers `run(sql)` from a dict (SnapshotResult, or an exception to raise) and records what was sent."""

    def __init__(self, answers: dict):
        self.answers = answers
        self.sent: list[str] = []

    def run(self, sql: str):
        self.sent.append(sql)
        answer = self.answers[sql]
        if isinstance(answer, Exception):
            raise answer
        return answer


def make_case(**overrides) -> Case:
    """A valid Case; keyword arguments override fields."""
    fields = dict(id="avg", question="average?", reference_sql="SELECT 4.0", expect_tables=["transactions"],
                  compare="scalar", tags=[], params={}, tolerance=0.01)
    return Case(**{**fields, **overrides})


def result(*rows, columns=("v",)) -> SnapshotResult:
    return SnapshotResult(columns=list(columns), rows=[tuple(r) for r in rows])


class FakeAgents:
    """Stands in for `agno.agent.Agent`: records how each agent was built and answers `run` from a script.

    Each scripted answer is a text (the model's reply) or an exception to raise. Calling the instance builds
    an "agent" (itself) and keeps the keyword arguments in `built`; prompts sent to `run` land in `prompts`.
    """

    def __init__(self, *answers):
        from types import SimpleNamespace
        self._namespace = SimpleNamespace
        self.answers = list(answers)
        self.built: list[dict] = []
        self.prompts: list[str] = []
        self.status = None

    def __call__(self, **kwargs):
        self.built.append(kwargs)
        return self

    def run(self, prompt: str):
        from agno.run.base import RunStatus
        self.prompts.append(prompt)
        answer = self.answers.pop(0)
        if isinstance(answer, Exception):
            raise answer
        return self._namespace(content=answer, status=self.status or RunStatus.completed)


class FakeExecute:
    """`execute(sql)` for the assistant: records every statement; a scripted error is raised for that call."""

    def __init__(self, *outcomes):
        self.outcomes = list(outcomes)
        self.sent: list[str] = []

    def __call__(self, sql: str) -> None:
        self.sent.append(sql)
        outcome = self.outcomes.pop(0) if self.outcomes else None
        if outcome is not None:
            raise outcome
