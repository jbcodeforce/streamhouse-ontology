"""Ask the LLM which tables join on which columns, then keep only suggestions the ontology can back up."""
import logging

from streamhouse_ontology.enrichment.context import OntologyIndex, Table, render_known_joins, render_table
from streamhouse_ontology.enrichment.llm import LLMError, StructuredLLM
from streamhouse_ontology.enrichment.models import AgentResult, JoinProposal, JoinProposals, Suggestion, clean_confidence
from streamhouse_ontology.ontology.graph import shortest_path
from streamhouse_ontology.ontology.models import Ontology

log = logging.getLogger(__name__)

PROMPT = """You are documenting a streaming data platform (Apache Flink SQL over Kafka topics).

Tables and columns:
{schema}

Joins already known (do not repeat them):
{known}

Suggest further joins between these tables, judging by column names, types and descriptions (for example a
column `customer_id` in one table that is the key of `customers`). Use only the tables and columns listed above,
spelled exactly as listed. Give each join a confidence between 0 and 1 and a one-sentence reason.

Answer with JSON only, in this form:
{{"joins": [{{"source_table": "...", "target_table": "...", "keys": [{{"source_column": "...", "target_column": "..."}}], "reasoning": "...", "confidence": 0.0}}]}}
Use {{"joins": []}} when there is nothing to suggest."""


class JoinsAgent:
    """Join suggestions are validated before anyone sees them: tables and columns must exist, the join must be
    new, and it must not close a cycle with the known and already accepted joins (a cycle would give agents a
    join path that loops)."""

    # Configure the join agent with its LLM, confidence floor and prompt size budget.
    def __init__(self, llm: StructuredLLM, min_confidence: float = 0.0, max_prompt_chars: int = 20000):
        self.llm = llm
        self.min_confidence = min_confidence
        self.max_prompt_chars = max_prompt_chars

    # Ask the LLM for joins between tables and return only the validated ones as suggestions.
    def infer_joins(self, ontology: Ontology) -> AgentResult:
        index = OntologyIndex(ontology)
        result = AgentResult()
        tables = index.with_columns()
        if len(tables) < 2:
            return result

        batches = self._batches(tables)
        if len(batches) > 1:
            result.warnings.append(f"joins: the ontology was split into {len(batches)} batches to fit the prompt "
                                   f"size; joins across batches are not suggested")
        proposals: list[JoinProposal] = []
        for batch in batches:
            if len(batch) < 2:
                continue
            prompt = PROMPT.format(schema="\n".join(render_table(t) for t in batch),
                                   known=render_known_joins(index, {t.id for t in batch}))
            try:
                proposals += self.llm.ask(prompt, JoinProposals).joins
            except LLMError as exc:
                result.warnings.append(f"joins: LLM call failed: {exc}")
            except KeyboardInterrupt:
                result.interrupted = True
                result.warnings.append("joins: interrupted; keeping what was proposed so far")
                break

        self._accept(proposals, index, result)
        return result

    # Split the tables so each prompt stays within the model's context budget.
    def _batches(self, tables: list[Table]) -> list[list[Table]]:
        """Consecutive groups of tables whose rendering fits max_prompt_chars (a group has at least one table)."""
        batches, current, size = [], [], 0
        for table in tables:
            length = len(render_table(table))
            if current and size + length > self.max_prompt_chars:
                batches.append(current)
                current, size = [], 0
            current.append(table)
            size += length
        return batches + [current]

    # Keep only join proposals that are real, new and acyclic, so unsafe LLM output never reaches review.
    def _accept(self, proposals: list[JoinProposal], index: OntologyIndex, result: AgentResult) -> None:
        adjacent = index.adjacency()
        seen: set[frozenset] = set()
        scored = []
        for p in proposals:
            confidence = clean_confidence(p.confidence)
            if confidence is None:
                result.warnings.append(f"joins: dropped {p.source_table} -> {p.target_table}: invalid confidence")
            else:
                scored.append((confidence, p))
        scored.sort(key=lambda item: -item[0])  # the most confident claim a cycle first

        for confidence, p in scored:
            label = f"{p.source_table} -> {p.target_table}"
            source, target = index.table(p.source_table), index.table(p.target_table)
            if source is None or target is None:
                unknown = p.source_table if source is None else p.target_table
                result.warnings.append(f"joins: dropped {label}: unknown table '{unknown}'")
                continue
            if source.id == target.id:
                result.warnings.append(f"joins: dropped {label}: joins a table to itself")
                continue
            keys = []
            for k in p.keys:
                left, right = source.column(k.source_column), target.column(k.target_column)
                if left is None or right is None:
                    bad, table = (k.source_column, source) if left is None else (k.target_column, target)
                    result.warnings.append(f"joins: dropped {label}: unknown column '{bad}' in table '{table.name}'")
                    keys = None
                    break
                keys.append((left.name, right.name))
            if keys is None:
                continue
            if not keys:
                result.warnings.append(f"joins: dropped {label}: no key columns")
                continue
            if confidence < self.min_confidence:
                result.warnings.append(f"joins: dropped {label}: confidence {confidence:.2f} is below the minimum "
                                       f"{self.min_confidence:.2f}")
                continue
            if index.knows_join(source.id, target.id, keys):
                result.warnings.append(f"joins: dropped {label}: already known to the ontology")
                continue
            identity = frozenset(frozenset({(source.id, a.lower()), (target.id, b.lower())}) for a, b in keys)
            if identity in seen:
                result.warnings.append(f"joins: dropped {label}: duplicate of a more confident suggestion")
                continue
            if shortest_path(adjacent, target.id, source.id):
                result.warnings.append(f"joins: dropped {label}: would close a join cycle")
                continue
            seen.add(identity)
            adjacent.setdefault(source.id, []).append(target.id)
            result.suggestions.append(Suggestion(
                type="join", entity=source.name, entity_id=source.id,
                detail={"target": target.name, "target_id": target.id, "keys": [list(k) for k in keys]},
                reasoning=p.reasoning.strip(), confidence=confidence))
