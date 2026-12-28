"""streamhouse-validate: run golden Flink SQL queries against the stored ontology.

    streamhouse-validate --golden-queries tests/golden_queries.json --db-url postgresql://...

Exit status is 1 when any query fails, so it can gate CI.
"""
import json
from pathlib import Path

import psycopg
import typer

from streamhouse_ontology.agent.golden import GoldenFileError, load_golden_queries, run_golden_queries
from streamhouse_ontology.agent.tools import AgentTools
from streamhouse_ontology.cli.common import configure_logging, fail, open_database, resolve_db_url
from streamhouse_ontology.storage.queries import StorageLayer

app = typer.Typer(help="Validate golden Flink SQL queries against the stored ontology.", add_completion=False)


# Gate CI by running golden Flink SQL queries against the stored ontology and failing on regressions.
@app.command()
def validate(
    golden_queries: Path = typer.Option(..., "--golden-queries", exists=True, dir_okay=False, help="JSON list of golden queries."),
    db_url: str | None = typer.Option(None, "--db-url", help="postgresql:// URL (default: $ONTOLOGY_DB_URL, then $DATABASE_URL)."),
    env_file: Path | None = typer.Option(None, "--env-file", exists=True, dir_okay=False, help="Load DATABASE_URL from this file."),
    strict: bool = typer.Option(False, "--strict", help="Treat warnings as failures."),
    as_json: bool = typer.Option(False, "--json", help="Print the results as JSON."),
    verbose: bool = typer.Option(False, "--verbose", "-v", help="Show debug logging."),
) -> None:
    """Check each golden query with the ontology: syntax, names, columns, joins, expected columns."""
    configure_logging(verbose)
    try:
        queries = load_golden_queries(golden_queries)
    except GoldenFileError as exc:
        fail(str(exc))
    conn = open_database(resolve_db_url(db_url, env_file))
    try:
        store = StorageLayer(conn)
        try:
            empty = not store.query_all_entities()
        except psycopg.errors.UndefinedTable:
            empty = True
        if empty:
            fail("the ontology database is empty; run streamhouse-build first")
        results = run_golden_queries(AgentTools(store), queries, strict)
    finally:
        conn.close()

    passed = sum(r["passed"] for r in results)
    if as_json:
        typer.echo(json.dumps({"passed": passed, "total": len(results), "results": results}, indent=2))
    else:
        for r in results:
            typer.echo(f"{'PASS' if r['passed'] else 'FAIL'} {r['id']}  {r['description']}".rstrip())
            for message in r["errors"]:
                typer.echo(f"  - {message}")
            for message in r["warnings"]:
                typer.echo(f"  ~ {message}")
        typer.echo(f"{passed}/{len(results)} passed")
    if passed < len(results):
        raise typer.Exit(1)


# Console-script entry point so `streamhouse-validate` runs the Typer app.
def main() -> None:
    app()


if __name__ == "__main__":
    main()
