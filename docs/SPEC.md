# Building Ontology on top of Streaming

[Apache Ossie](https://github.com/apache/ossie) (Incubating), formerly Open Semantic Interchange, is an open specification for both semantic layers and ontologies, expressing metrics, dimensions and relationships as well as broader business concepts and rules.

The goal of this repository is to build ontology from Schema in Avro, Json, Protobuf, from dbt models, for Flink SQLs or from the results of `show create table` within a Flink catalog. Using such ontology it will be more accurate to build Flink SQL using AI agents. 

The ontology holds terms mapped to columns, reviewed SQL attributes, and table/schema relationships.

## 1- Extract from Schema Registry. 

Use the REST API (/subjects, /subjects/{s}/versions/latest) to pull Avro and JSON Schema. Capture more than field names:

* record names and namespaces
* doc strings
* logical types (timestamp-millis, decimal)
* nullable unions
* enums and nested records
* key schema versus value schema
* schema references
* Confluent data contract metadata (tags, PII, rules), if you have it

## 2- Map to Ossie ontology. 

The LinkML Ossie generator already defines a convention you can copy: classes become EntityType concepts, enums and types become ValueType concepts, slots become relationships, and is_a and mixins become extends.

For Avro/JSON Schema the mapping would be:

| Source |	Ossie |
| --- | --- |
| Record or subject	 | EntityType |
| Enum, logical type	 | ValueType |
| Nested record or reference	 | relationship to another EntityType |
| doc	| description |
| Namespace	| iri prefix |

A quick shortcut is to convert Avro/JSON Schema to LinkML first, then run gen-ossie

## 3 LLM enrichment

This is the part to add semantics. Avro has no foreign keys, so the agent can’t know that orders.customer_id joins to the customers topic. Draft these with the LLM, mirroring Nvdia Auto Ontology’s draft-then-certify loop:

* join relationships, inferred from naming, key schemas and value overlap in sampled messages
* synonyms and business descriptions
* candidate metrics, such as revenue and order count

A human then approves or edits them, and only certified items get exposed.

## 4 Add the streaming semantics

A batch-oriented ontology doesn’t capture what Flink SQL needs:

* which topic or table backs each concept
* primary key (needed for upsert and temporal joins)
* event-time column and watermark
* changelog mode (append versus upsert)
* which joins are safe, since a regular join on unbounded streams keeps state forever

Ossie’s dataset and field layer is a natural place to bind these. I don’t know whether the current spec has an extension mechanism for custom properties, so check the repo before committing to a design.

## 5. Agent interface

Expose an MCP server with a few tools:

* list_concepts
* describe_concept
* find_join_path
* get_table_ddl
* validate_flink_sql

Have the agent generate SQL from certified concepts only. Validate it with EXPLAIN or a dry run against Flink, then feed errors back for repair. On Confluent Cloud, tables auto-map to subjects, so the binding in step 4 is mostly naming.

## 6 Evaluate

Assess a schema-only LLM control versus the ontology-grounded agent, scored by deterministic execution match with no LLM judge. Write 20–30 questions with golden Flink SQL and run them on bounded data.