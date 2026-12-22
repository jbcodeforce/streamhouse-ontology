---
name: flink-sql-with-ontology
description: Use when the user asks a business question in plain English that must be answered with a Flink SQL query on Confluent Cloud (for example "average transactions per month for customer X", "total spent per customer segment") and a Streamhouse ontology of the tables is available. Looks up the right tables, columns, joins and table names in the ontology before writing the query, and validates it. Do not use for DDL, streaming jobs or deployment.
---

# Writing Flink SQL from a business question with the ontology

The ontology is a catalog of the tables on the cluster: columns with Flink types, keys, event time, lineage, joins,
the medallion layer of each table and the name each table has on the cluster. Query it before writing SQL instead of
guessing table and column names. Answers come from querying the real data, so a wrong table name or a raw table
where a curated one exists gives a query that fails or returns the wrong number.

## Tools

`streamhouse-tools` is a command on the PATH (installed with the streamhouse-ontology project). All commands print
JSON and exit 0 even when the answer is `found: false`. They read the ontology database from `$ONTOLOGY_DB_URL`,
which is already set; do not look for or change the database.

| Command | Use it to |
| --- | --- |
| `streamhouse-tools describe <term or table>` | Find the table for a business term; see its columns, types, keys, event time, layer and `table_name` |
| `streamhouse-tools join-path <table_a> <table_b>` | Get the join keys and a ready FROM clause between two tables |
| `streamhouse-tools ddl <table>` | See the CREATE TABLE of a table |
| `streamhouse-tools search "<words>" --limit 5` | Find tables or columns by meaning when you do not know the name |
| `streamhouse-tools concepts` | List the tables |
| `streamhouse-tools validate --file query.sql` (or SQL on stdin) | Check syntax, table and column names, joins and layers before you answer |

## Steps

1. Pick out the business terms in the question (the things being counted, summed or grouped, and the filters).
2. For each term run `describe`. Read these fields:
   - `table_name`: the name to put in the SQL. It can differ from the ontology's own name (a raw source such as
     `transactions` is `cdc.public.transactions` on the cluster). Always backtick names that contain dots.
   - `layer` and `resolved_from`: a term resolves to the most curated table with that meaning (gold: `dim_`, `fct_`;
     then silver: `src_`, `stg_`; raw sources last). Use that table. Use a raw (bronze) table only when the user
     asks for raw data. If `preferred` is present, the table you asked for has a better one: switch to it.
   - `columns` with `flink_type`: use these exact column names and types. Do not invent columns.
   - `primary_key`, `event_time_column`, `temporal_join_safe`: needed for joins over time.
3. If the question needs data from two tables, run `join-path` and use its keys. If it answers `found: false`,
   say so and, if you still join, name the columns you joined on as an assumption.
4. Write exactly one SELECT in Flink SQL. It runs as a snapshot (bounded) query.
5. Run `validate`. Fix every error. Read every warning: "prefer ... (gold)" means use the curated table, "not a table
   name on the cluster" means you used the ontology's name instead of `table_name`, "column ... not found" means
   a wrong column. Repeat until it is clean or you can explain what is left.
6. If you can run queries (see the `flink-deploy` skill for snapshot queries), run it and check that the answer
   is plausible: a count of zero, or a number much too large, usually means a wrong table, filter or join.

## Flink SQL rules

- Cast with `CAST(x AS type)`, never `x::type`.
- Time: `DATE_FORMAT(ts, 'yyyy-MM')`, `YEAR(ts)`, `MONTH(ts)`, `TIMESTAMP_LTZ` columns compare with `TIMESTAMP '...'`.
  A timestamp stored as a string (raw CDC tables) needs a cast first.
- Average of counts needs floating point: `AVG(CAST(n AS DOUBLE))`; integer division truncates.
- `transaction_month`-style columns hold the month of the year, not year and month: to group by calendar month use
  the timestamp column.
- Do not use functions you are not sure exist in Flink (`DATEDIFF`, `GENERATE_DATE_ARRAY`, `DATE_TRUNC('month', ...)`
  with the PostgreSQL meaning). Prefer `DATE_FORMAT`, `YEAR`, `MONTH`, `TIMESTAMPDIFF`.
- Temporal joins (`FOR SYSTEM_TIME AS OF`) only when `temporal_join_safe` is true for the versioned table.
- Never write INSERT, CREATE or other statements: this skill produces one SELECT.

## What to answer with

Give the query, the tables it uses with their layer, and any assumption you made (the definition of "per month",
which of two possible columns you used, a join without a recorded key). Keep the explanation short.
