"""streamhouse-build: extract from every source, merge, store in PostgreSQL and embed.

Typical run (the database comes from --db-url, $ONTOLOGY_DB_URL or $DATABASE_URL, the registry from --registry-url or
$SCHEMA_REGISTRY_URL with $SCHEMA_REGISTRY_API_KEY / $SCHEMA_REGISTRY_API_SECRET):

    streamhouse-build --dbt-path ./dbt --flink-sql ./sql --schema-subject orders-value
"""
import functools
import logging
from pathlib import Path

import psycopg
import typer

from streamhouse_ontology.cli.common import (
    configure_logging,
    extract_subjects,
    fail,
    flink_to_json,
    open_database,
    read_sql_files,
    registry_extractor,
    resolve_db_url,
)
from streamhouse_ontology.embedding.pipeline import EmbeddingConfigError, EmbeddingPipeline
from streamhouse_ontology.extractors.dbt_extractor import DbtExtractor
from streamhouse_ontology.extractors.flink_sql_extractor import FlinkSqlExtractor
from streamhouse_ontology.ontology.builder import OntologyBuilder
from streamhouse_ontology.storage import db
from streamhouse_ontology.storage.queries import StorageLayer

log = logging.getLogger(__name__)

app = typer.Typer(help="Build the ontology from dbt, Flink SQL and Schema Registry and store it.", add_completion=False)


# Single entry point that turns dbt, Flink SQL and Schema Registry sources into the stored, embedded ontology.
@app.command()
def build(
    dbt_path: Path | None = typer.Option(None, "--dbt-path", exists=True, file_okay=False, help="dbt project directory."),
    flink_sql: list[Path] | None = typer.Option(
        None, "--flink-sql", exists=True, help="Flink SQL file or directory of *.sql; repeatable."),
    schema_subject: list[str] | None = typer.Option(
        None, "--schema-subject", help="Schema Registry subject, e.g. orders-value; repeatable."),
    registry_url: str | None = typer.Option(None, "--registry-url", help="Default: $SCHEMA_REGISTRY_URL."),
    db_url: str | None = typer.Option(None, "--db-url", help="postgresql:// URL (default: $ONTOLOGY_DB_URL, then $DATABASE_URL)."),
    db_name: str | None = typer.Option(
        None, "--db-name", help="Database to build into, overriding the one in the URL. Created if it does not exist."),
    env_file: Path | None = typer.Option(
        None, "--env-file", exists=True, dir_okay=False, help="Load DATABASE_URL and SCHEMA_REGISTRY_* from this file."),
    replace: bool = typer.Option(
        False, "--replace", help="Also delete stored entities that are not in this build (default: only add and update)."),
    confluent_cloud_defaults: bool = typer.Option(
        False, "--confluent-cloud-defaults",
        help="Tables without a WATERMARK get Confluent Cloud's implicit one: event time $rowtime, SOURCE_WATERMARK()."),
    no_embeddings: bool = typer.Option(False, "--no-embeddings", help="Skip the embedding step (it needs EMBEDDING_URL and EMBEDDING_MODEL)."),
    dry_run: bool = typer.Option(False, "--dry-run", help="Extract and merge, print the result, store nothing."),
    as_json: bool = typer.Option(False, "--json", help="Print the merged ontology as JSON (the summary goes to stderr)."),
    output: Path | None = typer.Option(None, "--output", "-o", help="Write the merged ontology as JSON to this file."),
    verbose: bool = typer.Option(False, "--verbose", "-v", help="Show debug logging."),
) -> None:
    """Extract from the given sources, merge them into one ontology and store it in PostgreSQL.

    Sources are extracted first, so a failing source stops the build before anything is written. A partial
    build (fewer sources than before) only adds and updates unless --replace is given.
    """
    configure_logging(verbose)
    log.info("build started: dbt=%s flink_sql=%s schema_subject=%s dry_run=%s no_embeddings=%s replace=%s",
             dbt_path, flink_sql, schema_subject, dry_run, no_embeddings, replace)
    if not (dbt_path or flink_sql or schema_subject):
        fail("no sources given; pass --dbt-path, --flink-sql and/or --schema-subject")
    url = None if dry_run else resolve_db_url(db_url, env_file)
    embedder = None
    if dry_run or no_embeddings:
        log.info("embedding skipped: %s", "--dry-run" if dry_run else "--no-embeddings")
    else:  # fail now, not after the extraction and the store
        try:
            embedder = EmbeddingPipeline()
        except EmbeddingConfigError as exc:
            log.error("embedding is not configured: %s", exc)
            fail(f"{exc}; or pass --no-embeddings")

    sources: dict[str, tuple] = {}
    dbt_metadata: dict = {}
    if dbt_path:
        try:
            extractor = DbtExtractor(str(dbt_path))
            sources["dbt"] = extractor.extract()
            dbt_metadata = extractor.extract_metadata()
        except FileNotFoundError as exc:
            fail(str(exc))
    if flink_sql:
        sources["flink"] = FlinkSqlExtractor().extract(read_sql_files(flink_sql))
    if schema_subject:
        sources["schema_registry"] = extract_subjects(registry_extractor(registry_url, env_file), schema_subject)

    if not verbose:  # the summary below lists the builder's warnings; do not print them twice
        logging.getLogger("streamhouse_ontology.ontology.builder").setLevel(logging.ERROR)
    dbt, flink, registry = sources.get("dbt", ([], [])), sources.get("flink", ([], [], {})), sources.get("schema_registry", ([], []))
    builder = OntologyBuilder()
    ontology = builder.merge(
        dbt_entities=dbt[0], dbt_relationships=dbt[1],
        flink_entities=flink[0], flink_relationships=flink[1], flink_metadata=flink[2],
        schema_entities=registry[0], schema_relationships=registry[1],
        dbt_metadata=dbt_metadata, confluent_cloud_defaults=confluent_cloud_defaults,
    )

    log.info("merged ontology: %d entities, %d relationships, %d warnings",
             len(ontology.entities), len(ontology.relationships), len(builder.warnings))
    say = functools.partial(typer.echo, err=as_json)  # keep stdout pure JSON when --json is given
    for name, found in sources.items():
        extra = f", {len(found[2])} tables with metadata" if name == "flink" else ""
        say(f"{name}: {len(found[0])} entities, {len(found[1])} relationships{extra}")
    say(f"merged: {len(ontology.entities)} entities, {len(ontology.relationships)} relationships, "
        f"{len(ontology.flink_metadata)} with Flink metadata")
    say(f"warnings: {len(builder.warnings)}")
    for warning in builder.warnings:
        say(f"  {warning}")
    if as_json or output:
        json_text = flink_to_json(ontology.entities, ontology.relationships, ontology.flink_metadata)
        if output:
            output.parent.mkdir(parents=True, exist_ok=True)
            output.write_text(json_text)
            say(f"written to {output}")
        if as_json:
            typer.echo(json_text)
    if dry_run:
        say("dry run: nothing written")
        return

    if db_name:
        url = db.with_database(url, db_name)
    try:
        if db.ensure_database(url):
            say("created database " + (db_name or "from the URL"))
    except psycopg.Error as exc:
        log.warning("could not check or create the database: %s", str(exc).strip().splitlines()[0])
    conn = open_database(url)
    try:
        db.migrate(conn)
        store = StorageLayer(conn)
        (store.replace_ontology if replace else store.persist_ontology)(ontology)
        say(f"stored in {conn.info.dbname} on {conn.info.host} ({'replaced' if replace else 'updated'})")
        if embedder:
            say(f"embedded: {embedder.embed_and_store(ontology.entities, store)} entities")
        else:
            log.info("no embeddings written (embedding was skipped)")
    finally:
        conn.close()


# Console-script entry point so `streamhouse-build` runs the Typer app.
def main() -> None:
    app()


if __name__ == "__main__":
    main()
