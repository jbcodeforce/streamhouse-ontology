"""streamhouse-enrich: have an LLM draft joins, synonyms and metrics for the stored ontology, then review them.

    streamhouse-enrich --dry-run                 # draft only: print the suggestions, store nothing
    streamhouse-enrich --only joins              # draft joins, approve / reject / edit each, store the approved

The database comes from --db-url, $ONTOLOGY_DB_URL or $DATABASE_URL; the model from LLM_URL, LLM_MODEL and LLM_API_KEY (or
--llm-url / --model), in the environment or a .env file.
"""
import json
from pathlib import Path

import psycopg
import typer

from streamhouse_ontology.cli.common import configure_logging, fail, open_database, resolve_db_url
from streamhouse_ontology.enrichment.llm import LLMConfigError, config_from_env, make_llm
from streamhouse_ontology.enrichment.models import Suggestion, fingerprint, without_known_text
from streamhouse_ontology.enrichment.orchestrator import EnrichmentOrchestrator
from streamhouse_ontology.enrichment.review import InteractiveReviewer, describe_suggestion
from streamhouse_ontology.storage.queries import StorageLayer

CATEGORIES = ("joins", "synonyms", "metrics")

app = typer.Typer(help="Draft enrichments for the stored ontology with an LLM and review them.", add_completion=False)


# Let an LLM draft joins, synonyms and metrics for the stored ontology, with a human approving each one.
@app.command()
def enrich(
    db_url: str | None = typer.Option(None, "--db-url", help="postgresql:// URL (default: $ONTOLOGY_DB_URL, then $DATABASE_URL)."),
    env_file: Path | None = typer.Option(None, "--env-file", exists=True, dir_okay=False,
                                         help="Load DATABASE_URL and LLM_* from this file."),
    llm_url: str | None = typer.Option(None, "--llm-url", help="OpenAI-compatible base URL (default: $LLM_URL)."),
    model: str | None = typer.Option(None, "--model", help="Model name (default: $LLM_MODEL)."),
    only: list[str] | None = typer.Option(None, "--only", help=f"Only this category: {', '.join(CATEGORIES)}; repeatable."),
    min_confidence: float = typer.Option(0.0, "--min-confidence", min=0.0, max=1.0, help="Drop suggestions below this."),
    dry_run: bool = typer.Option(False, "--dry-run", help="Print the suggestions, ask nothing, store nothing."),
    as_json: bool = typer.Option(False, "--json", help="With --dry-run: print the suggestions as JSON."),
    verbose: bool = typer.Option(False, "--verbose", "-v", help="Show debug logging."),
) -> None:
    """
    Draft joins, synonyms and metrics with an LLM; approve, reject or edit each; 
    store the approved ones.
    """
    configure_logging(verbose)
    unknown = sorted(set(only or ()) - set(CATEGORIES))
    if unknown:
        fail(f"unknown category {', '.join(unknown)}; choose from {', '.join(CATEGORIES)}")
    url = resolve_db_url(db_url, env_file)  # also loads the env file, which may hold the LLM settings
    try:
        config = config_from_env(url=llm_url, model=model)
    except LLMConfigError as exc:
        fail(str(exc))

    conn = open_database(url)
    try:
        store = StorageLayer(conn)
        try:
            ontology = store.load_ontology()
        except psycopg.errors.UndefinedTable:
            ontology = None
        if ontology is None or not ontology.entities:
            fail("the ontology database is empty; run streamhouse-build first")

        typer.echo("asking the model (this can take a while)...", err=True)
        orchestrator = EnrichmentOrchestrator(make_llm(config), store, min_confidence)
        drafts = orchestrator.draft_enrichments(ontology, only=set(only) if only else None)
        approved_before = store.query_enrichments()
        known = {(s.entity_id, s.type, fingerprint(s)) for s in approved_before if s.type != "synonym"}
        drafts = {k: [d for s in group if (d := without_known_text(s, approved_before)) is not None
                      and (d.entity_id, d.type, fingerprint(d)) not in known]
                  for k, group in drafts.items()}

        if dry_run:
            _print_drafts(drafts, orchestrator.warnings, as_json)
            return
        typer.echo(f"warnings: {len(orchestrator.warnings)}")
        for warning in orchestrator.warnings:
            typer.echo(f"  {warning}")
        approved = InteractiveReviewer(store, ontology, output=typer.echo).review_suggestions(drafts)
        store.persist_enrichments(approved)
        total = sum(len(group) for group in drafts.values())
        by_type = ", ".join(f"{k} {n}" for k in CATEGORIES if (n := sum(s.type == k[:-1] for s in approved)))
        typer.echo(f"approved {len(approved)} of {total}" + (f" ({by_type})" if by_type else ""))
    finally:
        conn.close()


# Show draft suggestions as text or JSON for --dry-run, so they can be inspected without storing anything.
def _print_drafts(drafts: dict[str, list[Suggestion]], warnings: list[str], as_json: bool) -> None:
    if as_json:
        typer.echo(json.dumps({"suggestions": {k: [s.to_dict() for s in group] for k, group in drafts.items()},
                               "warnings": warnings}, indent=2))
        return
    if not any(drafts.values()):
        typer.echo("nothing to review")
    for category, group in drafts.items():
        if not group:
            continue
        typer.echo(f"{category} ({len(group)}):")
        for s in group:
            title, lines = describe_suggestion(s)
            typer.echo(f"  [{s.confidence:.2f}] {title}")
            for line in lines:
                typer.echo(f"         {line}")
    typer.echo(f"warnings: {len(warnings)}")
    for warning in warnings:
        typer.echo(f"  {warning}")


# Console-script entry point so `streamhouse-enrich` runs the Typer app.
def main() -> None:
    app()


if __name__ == "__main__":
    main()
