"""streamhouse-export: write the stored ontology, with approved enrichments, as an Apache Ossie document."""
from pathlib import Path

import psycopg
import typer

from streamhouse_ontology.cli.common import configure_logging, fail, open_database, resolve_db_url
from streamhouse_ontology.ontology.ossie_export import to_ossie_document
from streamhouse_ontology.storage.queries import StorageLayer

app = typer.Typer(help="Export the stored ontology as an Apache Ossie document.", add_completion=False)


# Publish the stored ontology and its approved enrichments as an Ossie document other tools can consume.
@app.command()
def export(
    db_url: str | None = typer.Option(None, "--db-url", help="postgresql:// URL (default: $ONTOLOGY_DB_URL, then $DATABASE_URL)."),
    env_file: Path | None = typer.Option(None, "--env-file", exists=True, dir_okay=False, help="Load DATABASE_URL from this file."),
    fmt: str = typer.Option("yaml", "--format", help="yaml or json."),
    name: str = typer.Option("streamhouse", "--name", help="Name of the semantic model."),
    output: Path | None = typer.Option(None, "--output", "-o", help="Write to this file instead of printing."),
    verbose: bool = typer.Option(False, "--verbose", "-v", help="Show debug logging."),
) -> None:
    """Tables become datasets, columns fields, joins relationships; approved enrichments add synonyms and metrics."""
    configure_logging(verbose)
    if fmt not in ("yaml", "json"):
        fail("--format must be yaml or json")
    conn = open_database(resolve_db_url(db_url, env_file))
    try:
        store = StorageLayer(conn)
        try:
            ontology, enrichments = store.load_ontology(), store.query_enrichments()
        except psycopg.errors.UndefinedTable:
            ontology = None
        if ontology is None or not ontology.entities:
            fail("the ontology database is empty; run streamhouse-build first")
    finally:
        conn.close()
    try:
        document = to_ossie_document(ontology, enrichments, name)
    except ValueError as exc:
        fail(str(exc))
    text = document.to_ossie_yaml() if fmt == "yaml" else document.to_ossie_json()
    if output:
        output.parent.mkdir(parents=True, exist_ok=True)
        output.write_text(text)
        typer.echo(f"{len(document.datasets)} datasets, {len(document.relationships or [])} relationships; written to {output}")
    else:
        typer.echo(text)


# Console-script entry point so `streamhouse-export` runs the Typer app.
def main() -> None:
    app()


if __name__ == "__main__":
    main()
