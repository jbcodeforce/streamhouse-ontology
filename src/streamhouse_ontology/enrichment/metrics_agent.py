"""Ask the LLM for business metrics over a table, one table at a time, and keep only SQL that holds up."""
import sqlglot
from sqlglot import exp
from sqlglot.errors import SqlglotError

from streamhouse_ontology.enrichment.context import OntologyIndex, Table, render_table
from streamhouse_ontology.enrichment.llm import LLMError, StructuredLLM
from streamhouse_ontology.enrichment.models import AgentResult, MetricProposal, MetricProposals, Suggestion, clean_confidence
from streamhouse_ontology.extractors.sql_lineage import DEFAULT_DIALECT, split_statements
from streamhouse_ontology.ontology.models import Ontology

PROMPT = """You are documenting a streaming data platform (Apache Flink SQL over Kafka topics).

This table and its columns:
{table}

Propose business metrics that can be computed from this table alone, such as totals, counts or averages. Each
metric has a snake_case name, a one-sentence description, a definition that is ONE SQL aggregate expression over
this table's columns (for example SUM(amount) or COUNT(*)), and the columns it is usually grouped by
(dimensions). Use only the columns listed above, spelled exactly as listed. Give each metric a confidence
between 0 and 1 and a one-sentence reason.

Answer with JSON only, in this form:
{{"metrics": [{{"name": "...", "description": "...", "definition": "...", "dimensions": ["..."], "reasoning": "...", "confidence": 0.0}}]}}
Use {{"metrics": []}} when there is nothing sensible to propose."""


class MetricsAgent:
    """A metric is kept only if its definition parses as a single aggregate expression (no subqueries) over
    columns of the table; unknown dimensions are removed from it."""

    # Configure the metrics agent with its LLM and the minimum confidence to keep.
    def __init__(self, llm: StructuredLLM, min_confidence: float = 0.0):
        self.llm = llm
        self.min_confidence = min_confidence

    # Ask the LLM for business metrics per table and return the validated ones as suggestions.
    def propose_metrics(self, ontology: Ontology) -> AgentResult:
        result = AgentResult()
        for table in OntologyIndex(ontology).with_columns():
            try:
                answer = self.llm.ask(PROMPT.format(table=render_table(table)), MetricProposals)
            except LLMError as exc:
                result.warnings.append(f"metrics: LLM call for table '{table.name}' failed: {exc}")
                continue
            except KeyboardInterrupt:
                result.interrupted = True
                result.warnings.append("metrics: interrupted; keeping what was proposed so far")
                break
            self._accept(result, table, answer.metrics)
        return result

    # Drop invalid, duplicate or low-confidence metrics and unknown dimensions before human review.
    def _accept(self, result: AgentResult, table: Table, proposals: list[MetricProposal]) -> None:
        scored = [(clean_confidence(p.confidence), p) for p in proposals]
        scored = [(c, p) for c, p in scored if c is not None and c >= self.min_confidence]
        seen: set[str] = set()
        for confidence, p in sorted(scored, key=lambda item: -item[0]):
            name, definition = p.name.strip(), p.definition.strip()
            if not name:
                result.warnings.append(f"metrics: dropped a metric without a name on table '{table.name}'")
                continue
            problem = metric_problem(table, definition) if definition else "has no definition"
            if problem:
                result.warnings.append(f"metrics: dropped '{name}' on table '{table.name}': {problem}")
                continue
            if name.lower() in seen:
                result.warnings.append(f"metrics: dropped '{name}' on table '{table.name}': duplicate name")
                continue
            seen.add(name.lower())
            dimensions = []
            for d in p.dimensions:
                column = table.column(d)
                if column is None:
                    result.warnings.append(f"metrics: removed unknown dimension '{d}' from '{name}' on table '{table.name}'")
                else:
                    dimensions.append(column.name)
            result.suggestions.append(Suggestion(
                type="metric", entity=table.name, entity_id=table.id,
                detail={"name": name, "description": p.description.strip(), "definition": definition,
                        "dimensions": dimensions},
                reasoning=p.reasoning.strip(), confidence=confidence))


# Guarantee a suggested metric is a single aggregate over real columns, so it is safe to use in SQL.
def metric_problem(table: Table, definition: str) -> str | None:
    """Why the definition cannot be a metric over this table, or None if it can."""
    statements = split_statements(f"SELECT {definition}")
    try:
        tree = sqlglot.parse_one(statements[0], read=DEFAULT_DIALECT) if len(statements) == 1 else None
    except SqlglotError:
        tree = None
    if not isinstance(tree, exp.Select) or len(tree.expressions) != 1:
        return "cannot parse the definition as one SQL expression"
    expression = tree.expressions[0]
    if expression.find(exp.Subquery, exp.Select):
        return "is not a plain aggregate expression (subqueries are not allowed)"
    if not expression.find(exp.AggFunc):
        return "is not an aggregate expression"
    for column in expression.find_all(exp.Column):
        if (column.table and column.table.lower() != table.name.lower()) or table.column(column.name) is None:
            return f"unknown column '{column.sql()}' (not in table '{table.name}')"
    return None
