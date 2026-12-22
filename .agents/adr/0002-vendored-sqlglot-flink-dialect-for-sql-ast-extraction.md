# Vendored sqlglot Flink Dialect for SQL AST Extraction

Parsing Flink SQL scripts requires handling custom streaming DDL syntax such as `WATERMARK FOR`, `DISTRIBUTED BY`, and `METADATA VIRTUAL` columns. We decided to vendor and extend a dedicated Flink dialect on top of sqlglot (`src/streamhouse_ontology/sqlglot_flink/dialect.py:12`, `src/streamhouse_ontology/sqlglot_flink/parser.py:10`). This provides native Python AST parsing and lineage extraction without introducing a JVM dependency or relying on brittle regex patterns (`src/streamhouse_ontology/extractors/sql_lineage.py:1`).

## Considered Options

- **Java Flink Calcite Parser via Py4J / Subprocess**: High latency and requires a Java runtime environment.
- **Regex-based SQL Extraction**: Prone to syntax edge cases, comments, and subquery misinterpretation.
