"""Output helpers shared by the CLI commands."""
import json
import logging
import os
from dataclasses import asdict
from logging.handlers import RotatingFileHandler
from pathlib import Path
from typing import NoReturn

import psycopg
import typer
from dotenv import find_dotenv, load_dotenv

from streamhouse_ontology.extractors.schema_registry_extractor import SchemaRegistryError, SchemaRegistryExtractor
from streamhouse_ontology.ontology.models import Entity, FlinkMetadata, Relationship
from streamhouse_ontology.storage import db


DEFAULT_LOG_FILE = "streamhouse-ontology.log"


# Give every command the same quiet stderr plus durable file logging so runs can be audited afterwards.
def configure_logging(verbose: bool, log_file: Path | None = None) -> None:
    """Send warnings to stderr (-v adds info/debug) and append everything from INFO up (DEBUG with -v) to a file.

    The file is `log_file`, else $STREAMHOUSE_LOG_FILE, else ./streamhouse-ontology.log. If it cannot be opened,
    the command goes on with stderr logging only."""
    stderr = logging.StreamHandler()
    stderr.setLevel(logging.DEBUG if verbose else logging.WARNING)
    stderr.setFormatter(logging.Formatter("%(asctime)s %(levelname)s %(message)s"))
    handlers: list[logging.Handler] = [stderr]

    path = log_file or Path(os.environ.get("STREAMHOUSE_LOG_FILE", DEFAULT_LOG_FILE))
    file_level = logging.DEBUG if verbose else logging.INFO
    try:
        to_file = RotatingFileHandler(path, maxBytes=5_000_000, backupCount=3, encoding="utf-8")
    except OSError as exc:
        typer.echo(f"warning: cannot write log file {path}: {exc}", err=True)
    else:
        to_file.setLevel(file_level)
        to_file.setFormatter(logging.Formatter("%(asctime)s %(levelname)s %(name)s %(message)s"))
        handlers.append(to_file)

    logging.basicConfig(level=min(h.level for h in handlers), handlers=handlers, force=True)
    # Agno logs the failure of every parse attempt as multi-line pydantic dumps; our own warnings say it briefly.
    logging.getLogger("agno").setLevel(logging.DEBUG if verbose else logging.CRITICAL)


# Give every command one clean error exit path instead of tracebacks.
def fail(message: str) -> NoReturn:
    """Print `error: <message>` to stderr and exit with status 1."""
    typer.echo(f"error: {message}", err=True)
    raise typer.Exit(1)


# Let commands pick up database and registry settings from a .env file without hard-coding them.
def load_env(env_file: Path | None) -> None:
    """Load variables from `env_file`, or from a .env file found from the working directory upward."""
    load_dotenv(env_file or find_dotenv(usecwd=True))


# Turn --flink-sql files and directories into one script for the Flink extractor.
def read_sql_files(paths: list[Path]) -> str:
    """The text of the given .sql files, and of every *.sql under the given directories, as one script."""
    files = [f for p in paths for f in (sorted(p.rglob("*.sql")) if p.is_dir() else [p])]
    if not files:
        fail(f"no .sql files under {', '.join(str(p) for p in paths)}")
    return "\n;\n".join(f.read_text() for f in files)


# Build the Schema Registry client from flags and environment so credentials never live in code.
def registry_extractor(url: str | None, env_file: Path | None) -> SchemaRegistryExtractor:
    """A Schema Registry client from --url / $SCHEMA_REGISTRY_URL and $SCHEMA_REGISTRY_API_KEY/SECRET."""
    load_env(env_file)
    url = url or os.environ.get("SCHEMA_REGISTRY_URL")
    if not url:
        fail("no registry URL; pass --url or set SCHEMA_REGISTRY_URL")
    return SchemaRegistryExtractor(
        url, os.environ.get("SCHEMA_REGISTRY_API_KEY"), os.environ.get("SCHEMA_REGISTRY_API_SECRET")
    )


# Pull every requested subject from the registry and stop cleanly on the first failure.
def extract_subjects(extractor: SchemaRegistryExtractor, subjects: list[str]) -> tuple[list[Entity], list[Relationship]]:
    """Extract every subject, stopping with a clean error at the first registry failure."""
    entities: list[Entity] = []
    relationships: list[Relationship] = []
    for subject in subjects:
        try:
            found_entities, found_relationships = extractor.extract(subject)
        except SchemaRegistryError as exc:
            fail(str(exc))
        entities += found_entities
        relationships += found_relationships
    return entities, relationships


# Choose the ontology database without reading .env files, so agents cannot hit another database by accident.
def db_url_from_env(db_url: str | None) -> str | None:
    """The ontology database URL: the argument, else $ONTOLOGY_DB_URL, else $DATABASE_URL; no .env file is read.

    ONTOLOGY_DB_URL comes before DATABASE_URL so that the application database of a project whose environment is
    loaded into the shell (the c360 demo's DATABASE_URL) never receives the ontology tables."""
    return db_url or os.environ.get("ONTOLOGY_DB_URL") or os.environ.get("DATABASE_URL")


# Find the ontology database URL for build-time commands, failing early with a clear message.
def resolve_db_url(db_url: str | None, env_file: Path | None) -> str:
    """The database URL from --db-url, $ONTOLOGY_DB_URL or $DATABASE_URL (also read from an env file)."""
    load_env(env_file)
    url = db_url_from_env(db_url)
    if not url:
        fail("no database URL; pass --db-url or set ONTOLOGY_DB_URL (or DATABASE_URL)")
    return url


# Connect to the ontology database without leaking a password-bearing URL in error output.
def open_database(url: str) -> psycopg.Connection:
    """Connect, or stop with a clean error that does not echo the URL (it may contain a password)."""
    try:
        return db.connect_url(url)
    except psycopg.Error as exc:
        fail(f"cannot connect to the database: {str(exc).strip().splitlines()[0]}")


# Serialize extraction results as JSON so builds can be inspected, diffed or saved to a file.
def flink_to_json(entities: list[Entity], relationships: list[Relationship],
                  metadata: dict[str, FlinkMetadata]) -> str:
    """Serialize Flink extraction results as {"entities", "relationships", "flink_metadata": {entity_id: {...}}}."""
    return json.dumps(
        {"entities": [asdict(e) for e in entities],
         "relationships": [asdict(r) for r in relationships],
         "flink_metadata": {entity_id: asdict(m) for entity_id, m in metadata.items()}},
        indent=2,
    )
