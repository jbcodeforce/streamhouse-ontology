"""Ask the LLM for business synonyms and better descriptions, one table at a time."""
from streamhouse_ontology.enrichment.context import OntologyIndex, Table, render_table
from streamhouse_ontology.enrichment.llm import LLMError, StructuredLLM
from streamhouse_ontology.enrichment.models import AgentResult, EntityText, Suggestion, SynonymProposals, clean_confidence
from streamhouse_ontology.ontology.models import Ontology

PROMPT = """You are documenting a streaming data platform (Apache Flink SQL over Kafka topics).

This table and its columns:
{table}

For the table and for each column, suggest business synonyms (other words people use for the same thing) and,
where the description is missing or poor, a better one-sentence description. Only describe the columns listed
above, spelled exactly as listed. Leave a description empty when the current one is fine. Give each entry a
confidence between 0 and 1.

Answer with JSON only, in this form:
{{"table": {{"name": "...", "description": "...", "synonyms": ["..."], "reasoning": "...", "confidence": 0.0}},
 "columns": [{{"name": "...", "description": "...", "synonyms": ["..."], "reasoning": "...", "confidence": 0.0}}]}}"""


class SynonymsAgent:
    """Suggestions that repeat what is already there, or name columns that do not exist, are dropped."""

    # Configure the synonyms agent with its LLM and the minimum confidence to keep.
    def __init__(self, llm: StructuredLLM, min_confidence: float = 0.0):
        self.llm = llm
        self.min_confidence = min_confidence

    # Ask the LLM for synonyms and better descriptions per table and return the useful ones.
    def suggest_synonyms(self, ontology: Ontology) -> AgentResult:
        result = AgentResult()
        for table in OntologyIndex(ontology).with_columns():
            try:
                answer = self.llm.ask(PROMPT.format(table=render_table(table)), SynonymProposals)
            except LLMError as exc:
                result.warnings.append(f"synonyms: LLM call for table '{table.name}' failed: {exc}")
                continue
            except KeyboardInterrupt:
                result.interrupted = True
                result.warnings.append("synonyms: interrupted; keeping what was proposed so far")
                break
            if answer.table is not None:
                self._add(result, table, None, answer.table)
            for text in answer.columns:
                column = table.column(text.name)
                if column is None:
                    result.warnings.append(f"synonyms: dropped unknown column '{text.name}' in table '{table.name}'")
                    continue
                self._add(result, table, column, text)
        return result

    # Turn one table or column answer into a suggestion only if it adds a new description or synonym.
    def _add(self, result: AgentResult, table: Table, column, text: EntityText) -> None:
        name, entity_id, original = (table.name, table.id, table.description) if column is None else (
            column.name, column.id, column.description)
        confidence = clean_confidence(text.confidence)
        if confidence is None or confidence < self.min_confidence:
            return
        description = " ".join(text.description.split())
        if description.lower() == " ".join(original.split()).lower():
            description = ""
        synonyms, seen = [], {name.lower()}
        for s in text.synonyms:
            s = s.strip()
            if s and s.lower() not in seen:
                seen.add(s.lower())
                synonyms.append(s)
        if not description and not synonyms:
            return
        result.suggestions.append(Suggestion(
            type="synonym", entity=name, entity_id=entity_id,
            detail={"table": None if column is None else table.name, "description": description or None,
                    "original_description": original, "synonyms": synonyms},
            reasoning=text.reasoning.strip(), confidence=confidence))
