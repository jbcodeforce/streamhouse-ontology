# Non-Raising Error Payloads with Fuzzy Suggestions in Agent Tools

LLM agents querying ontology tools frequently encounter typographical errors or casing mismatches that would terminate execution if exposed as exceptions. We decided that all agent tools return structured JSON dictionaries and lists with `{"found": False, "did_you_mean": [...]}` suggestions instead of throwing exceptions (`src/streamhouse_ontology/agent/tools.py:1`, `src/streamhouse_ontology/agent/tools.py:138`). This allows AI agents to autonomously recover from invalid lookups and correct their subsequent queries without halting agent workflows (`src/streamhouse_ontology/agent/tools.py:67`).

## Considered Options

- **Raising Custom Python Exceptions**: Breaks tool execution loops in agent frameworks when a concept is mistyped.
- **Returning Generic Null Values**: Provides no actionable correction signals for agent query refinement.
