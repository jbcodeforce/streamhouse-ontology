# Build Ontology for a Streamhouse Project

> Created Nov 2026 - Last Update 12/28/2026

The goal of this repository, is to implement a set of tools to build an ontology of a streaming data platform, a streamhouse, so that LLM agents can write semantically correct Flink SQL.

> This repository was started as a [research](https://github.com/jbcodeforce/research) specified by me and implemented with IBM Bob, Anthropic Claude, local LLM with pi.dev. Then completely refactorised by me, while AI was used for test developments, code documentation and as advisor on some code improvement. I also used [this engineering AI skills and tools](https://github.com/jbcodeforce/engineering) based on Matt Pocock's work to see how it may help on this project.

Using an agent to write Flink SQL queries only sees table names, or a simple table definition, guesses at joins, event time and keys. This project extracts what is already known about the platform from three places, merges it into an ontology based on [Apache Ossie](https://github.com/apache/ossie), and stores it in PostgreSQL with pgvector so an agent can query it.

User then use LLM agent with tools defined in this repository to use the ontology so Flink SQL queries will be more accurate. For example user may be able to execute queries on Streamhouse data:

> Give me the customer name, email, phone number for each order not cancelled

The three sources are:

| Source | What it knows | Extractor |
|---|---|---|
| dbt project | models, sources, columns, descriptions, lineage, joins | `streamhouse-build --dbt-path` |
| Flink SQL (DDL and DML, or `SHOW CREATE TABLE` output) | tables, columns and types, primary keys, watermarks (event time), changelog mode, topics, joins, lineage | `streamhouse-build --flink-sql` |
| Confluent Schema Registry (Avro, JSON Schema, Protobuf) | records, fields, types, logical types, nullability | `streamhouse-build --schema-subject` |


## How it works

The diagrams below presents the methodology, when working on a Streamhouse project:

![](./docs/diagrams/method.drawio.png)

Once the Ontology is built from an existing Streamhouse project, end user may interact with a LLM, and the tools of this repository to query business data persisted in the Streamhouse. Here are some example of prompts to generate the Flink SQL and execute it:

```sh
```

To support the ontology creation I also used another project: [the Streamhouse customer 360 demonstration.](https://github.com/jbcodeforce/streamhouse_c360_demo)

[See the first specifications](./docs/SPEC.md) defined for research.

## Quick start

For real project usage, starting from a Confluent dbt project, or with Flink SQL, see the [docs/usage.md](docs/usage.md) as a walk through every step with real output, including the agent tools.

For testing with all elements of this repository [see the dev practice notes](./docs/dev_practices.md).

---

# Does the ontology help an agent write Flink SQL?

A measured comparison, run on the streamhouse_c360_demo pipeline deployed on Confluent Cloud. An Agno agent, the `QueryAssistant`, turns a plain-English business question into one Flink SQL query. The same model answers the same questions in three arms, and each final query is executed as a snapshot query and compared with the result of a reference query.

Tests gave 97% right answers with the ontology against 62% with DDL and 14% with no context.

The [code is under src/query-assistant-demo](https://github.com/jbcodeforce/streamhouse-ontology/tree/main/src/query-assistant-demo).