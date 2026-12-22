# Apache Ossie Core Model with Flink Streaming Vendor Extensions

The ontology model needs to align with emerging semantic interchange specifications while retaining Flink streaming runtime properties like changelog modes and watermarks. We decided to map datasets and columns directly to Apache Ossie EntityType and ValueType primitives, and attach streaming semantics via a dedicated metadata model and Ossie vendor extensions (`src/streamhouse_ontology/ontology/models.py:16`, `src/streamhouse_ontology/ontology/ossie_export.py:10`). This preserves open-standard semantic compatibility without losing critical streaming execution constraints (`src/streamhouse_ontology/ontology/ossie_export.py:145`).

## Considered Options

- **Proprietary Ontology Schema**: Isolates the project from broader semantic and metric layer tooling.
- **Pure Ossie without Extensions**: Drops stream-specific requirements needed for temporal joins and changelog handling.
