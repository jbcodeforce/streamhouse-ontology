# Two-Phase Draft-and-Certify Loop for LLM Enrichment

Language model inference discovers unstated semantic links like foreign-key joins, synonyms, and metrics, but risks injecting hallucinated references or cyclic joins into the ontology. We decided to separate enrichment into an automated draft phase with deterministic ontology validation and a human review session before storing approved items in enrichment metadata (`src/streamhouse_ontology/enrichment/orchestrator.py:12`, `src/streamhouse_ontology/cli/enrich.py:1`). This ensures that only structurally verified and human-certified enrichments reach downstream SQL generation agents (`src/streamhouse_ontology/enrichment/review.py:1`).

## Considered Options

- **Direct Unsupervised LLM Mutation**: Corrupts ontology graph accuracy with invalid keys or cyclic relationships.
- **Pure Manual Entry**: Time-consuming and fails to leverage LLMs for high-volume semantic mapping across large schemas.
