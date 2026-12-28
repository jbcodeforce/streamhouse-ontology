"""streamhouse-tools: the agent tools over a stored ontology as a command line, for agents that only have a shell.

    streamhouse-tools describe transactions
    streamhouse-tools join-path dim_customers dim_transactions
    echo "SELECT ..." | streamhouse-tools validate

Every command prints JSON and exits 0, including `found: false` answers (the agent reads those). The database
comes from --db-url, else $ONTOLOGY_DB_URL, else $DATABASE_URL; no .env file is read, so an agent working in
another directory cannot pick up a different database by accident.
"""
import json
import sys
from pathlib import Path

import psycopg
import typer

from streamhouse_ontology.agent.tools import AgentTools
from streamhouse_ontology.cli.common import db_url_from_env, fail, open_database
from streamhouse_ontology.embedding.pipeline import EmbeddingConfigError, EmbeddingPipeline
from streamhouse_ontology.storage.queries import StorageLayer

app = typer.Typer(help="Query the stored ontology: tables, columns, joins, DDL, search and SQL validation.",
                  add_completion=False)
DB_URL = typer.Option(None, "--db-url", help="postgresql:// URL (default: $ONTOLOGY_DB_URL, then $DATABASE_URL).")


# Open the ontology database for a tool call and refuse an empty one so the agent gets a clear next step.
def _connect(db_url: str | None) -> psycopg.Connection:
    """A connection to the ontology database; stops with a clean error when none is configured or it is empty."""
    url = db_url_from_env(db_url)
    if not url:
        fail("no database URL; pass --db-url or set ONTOLOGY_DB_URL")
    conn = open_database(url)
    if not StorageLayer(conn).query_all_entities():
        conn.close()
        fail("the ontology database is empty; build it with streamhouse-build first")
    return conn


# Print tool results as JSON, the one output format an agent with only a shell can parse.
def _emit(data) -> None:
    typer.echo(json.dumps(data, indent=2, default=str))


# Share the connect, call and print flow so each tool command stays a one-line wrapper over AgentTools.
def _run(db_url: str | None, call, embeddings: bool = False) -> None:
    """Open the database, call `call(tools)` and print its result as JSON."""
    conn = _connect(db_url)
    try:
        try:
            embedder = EmbeddingPipeline() if embeddings else None
        except EmbeddingConfigError as exc:
            fail(str(exc))
        _emit(call(AgentTools(StorageLayer(conn), embedder)))
    finally:
        conn.close()


# Make Typer keep every tool as a named subcommand even though there is only a handful.
@app.callback()
def _callback() -> None:
    """Keeps every tool a named command."""


# Let an agent list the tables in the ontology as its starting point.
@app.command()
def concepts(fields: bool = typer.Option(False, "--fields", help="Also list column names."), db_url: str | None = DB_URL) -> None:
    """Names of the tables in the ontology."""
    _run(db_url, lambda tools: tools.list_concepts(include_fields=fields))


# Give an agent one call that returns a table's columns, keys, event time, joins and lineage.
@app.command()
def describe(name: str = typer.Argument(..., help="A table, a business term or a column name."), db_url: str | None = DB_URL) -> None:
    """Describe a table: name on the cluster, layer, columns and types, keys, event time, joins, lineage."""
    _run(db_url, lambda tools: tools.describe_concept(name))


# Hand an agent verified join keys and a ready FROM clause instead of letting it guess joins.
@app.command("join-path")
def join_path(table_a: str = typer.Argument(...), table_b: str = typer.Argument(...), db_url: str | None = DB_URL) -> None:
    """The join keys between two tables and a ready FROM clause."""
    _run(db_url, lambda tools: tools.find_join_path(table_a, table_b))


# Give an agent the CREATE TABLE statement of a table so it can reference real columns and types.
@app.command()
def ddl(name: str = typer.Argument(..., help="A table or a business term."), db_url: str | None = DB_URL) -> None:
    """The CREATE TABLE statement of a table."""
    _run(db_url, lambda tools: tools.get_table_ddl(name))


# Let an agent find tables and columns by meaning when it does not know their names.
@app.command()
def search(query: str = typer.Argument(..., help="Words describing what you look for."),
           limit: int = typer.Option(5, "--limit", help="Number of hits."), db_url: str | None = DB_URL) -> None:
    """Tables and columns closest in meaning to the words."""
    _run(db_url, lambda tools: tools.search_semantic(query, limit), embeddings=True)


# Let an agent check its Flink SQL against the ontology before running it.
@app.command()
def validate(file: Path | None = typer.Option(None, "--file", exists=True, dir_okay=False, help="SQL file (default: stdin)."),
             db_url: str | None = DB_URL) -> None:
    """Check Flink SQL: syntax, table and column names, joins, and use of raw tables where curated ones exist."""
    sql = file.read_text() if file else ("" if sys.stdin.isatty() else typer.get_text_stream("stdin").read())
    if not sql.strip():
        fail("no SQL given; pass --file or pipe the query on stdin")
    _run(db_url, lambda tools: tools.validate_flink_sql(sql))


# Console-script entry point so `streamhouse-tools` runs the Typer app.
def main() -> None:
    app()
