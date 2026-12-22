"""Run the questions through the arms, score every answer, print the comparison; also ask one question."""
import os
from collections.abc import Callable
from dataclasses import dataclass, field
from pathlib import Path

import typer
from dotenv import dotenv_values

from query_assistant.cases import Case, CasesFileError, load_cases
from query_assistant.ontology_db import cluster_tables, open_ontology
from query_assistant.query_assistant import ARMS, Arm, QueryAssistant, build_model, ddl_for_tables
from query_assistant.claude_assistant import ClaudeAssistant
from query_assistant.ontology_db import DEFAULT_URL
from query_assistant.report import render_report, render_usage
from query_assistant.scoring import EmptyReferenceError, ScoredRun, reference_result, score_sql
from query_assistant.snapshot import InfraError, SnapshotError, SnapshotRunner, connect_from_env, redact
from streamhouse_ontology.cli.common import configure_logging, fail, load_env
from streamhouse_ontology.embedding.pipeline import EmbeddingConfigError
from streamhouse_ontology.enrichment.llm import LLMConfigError, LLMError, config_from_env

# What --env-file may set: Confluent settings only. The c360 .env also holds its own LLM_* settings, which
# must not replace the ones chosen for this demo.
CLUSTER_ENV_PREFIXES = ("FLINK_", "CLOUD_", "CONFLUENT_", "SCHEMA_REGISTRY_", "ENVIRONMENT_ID")
REQUIRED_ENV = ("FLINK_API_KEY", "FLINK_API_SECRET", "FLINK_ENV_ID", "FLINK_ORG_ID", "CLOUD_PROVIDER", "CLOUD_REGION")

app = typer.Typer(help="Ask the QueryAssistant, or compare it with and without the ontology.", add_completion=False)


@dataclass
class RunResults:
    runs: list[ScoredRun] = field(default_factory=list)
    skipped: dict[str, str] = field(default_factory=dict)  # case id -> why it was not run


def run_cases(cases: list[Case], arms: list[str], k: int, assistant_factory: Callable[[str], object], runner, ontology,
              progress: Callable[[ScoredRun], None] | None = None) -> RunResults:
    """Every case through every arm k times. The reference result is computed once per case; a case whose
    reference is empty or cannot be run is skipped with the reason. A failing cluster or model during `ask`
    gives a run flagged as an infrastructure error and the run goes on."""
    assistants = {arm: assistant_factory(arm) for arm in arms}
    results = RunResults()
    for case in cases:
        try:
            expected = reference_result(case, runner)
        except (EmptyReferenceError, SnapshotError) as exc:
            results.skipped[case.id] = redact(str(exc))
            continue
        for arm in arms:
            for n in range(1, k + 1):
                try:
                    sql = assistants[arm].ask(case.question).sql
                except (InfraError, LLMError) as exc:
                    scored = ScoredRun(case_id=case.id, arm=arm, run=n, sql=None, infra_error=True, error=redact(str(exc)))
                else:
                    scored = score_sql(sql, case, arm, n, ontology, runner, expected)
                results.runs.append(scored)
                if progress:
                    progress(scored)
    return results


def load_cluster_env(path: Path | None) -> None:
    """Set the Confluent variables of an env file, replacing what the shell already holds (a stale variable of
    another environment would otherwise win silently). Other variables of the file are ignored."""
    if path is None:
        return
    for name, value in dotenv_values(path).items():
        if value is not None and name.startswith(CLUSTER_ENV_PREFIXES):
            os.environ[name] = value


def _open_world(arms: list[str], ontology_url: str | None):
    """The cluster runner, the ontology, its tools and (when an arm needs it) the DDL of the domain tables."""
    missing = [name for name in REQUIRED_ENV if not os.environ.get(name)]
    if missing:
        fail(f"missing Confluent settings {', '.join(missing)}; pass --env-file with the c360 .env")
    runner = SnapshotRunner(connect_from_env)
    try:
        _, ontology, tools = open_ontology(ontology_url)
    except EmbeddingConfigError as exc:
        fail(str(exc))
    ddl = ddl_for_tables(runner, cluster_tables(ontology)) if "ddl" in arms else ""
    return runner, ontology, tools, ddl


def make_assistants(arms: list[str], llm_url: str | None = None, model: str | None = None,
                    ontology_url: str | None = None) -> tuple[Callable[[str], QueryAssistant], object, SnapshotRunner]:
    """The real world: model, cluster runner, ontology and tools; the DDL of the domain tables is fetched once."""
    load_env(None)
    try:
        config = config_from_env(url=llm_url, model=model)
    except LLMConfigError as exc:
        fail(str(exc))
    runner, ontology, tools, ddl = _open_world(arms, ontology_url)
    llm = build_model(config)

    def execute(sql: str) -> None:
        runner.run(sql)

    return (lambda arm: QueryAssistant(llm, arm, execute, tools=tools, schema_ddl=ddl)), ontology, runner


def make_claude_assistants(arms: list[str], model: str = "sonnet", ontology_url: str | None = None,
                           claude_bin: str = "claude") -> tuple[Callable[[str], ClaudeAssistant], object, SnapshotRunner]:
    """Like make_assistants, with Claude Code as the model; the ontology arm gets the skill and its database URL."""
    runner, ontology, _, ddl = _open_world(arms, ontology_url)
    url = ontology_url or os.environ.get("ONTOLOGY_DB_URL") or DEFAULT_URL

    def execute(sql: str) -> None:
        runner.run(sql)

    return (lambda arm: ClaudeAssistant(arm, execute, model=model, schema_ddl=ddl, ontology_db_url=url,
                                        claude_bin=claude_bin)), ontology, runner


def _arms(text: str) -> list[str]:
    arms = [a.strip() for a in text.split(",") if a.strip()]
    unknown = [a for a in arms if a not in ARMS]
    if unknown or not arms:
        fail(f"unknown arm {', '.join(unknown) or text!r}; choose from {', '.join(ARMS)}")
    return arms


@app.callback()
def _callback() -> None:
    """Keeps `ask` and `run` as named commands."""


@app.command()
def ask(
    question: str = typer.Argument(..., help="A business question in plain English."),
    arm: str = typer.Option("ontology", "--arm", help="none, ddl or ontology."),
    execute: bool = typer.Option(False, "--execute", help="Also run the final query and print its rows."),
    env_file: Path | None = typer.Option(None, "--env-file", exists=True, dir_okay=False, help="c360 .env (Confluent settings)."),
    llm_url: str | None = typer.Option(None, "--llm-url", help="Default: $LLM_URL."),
    model: str | None = typer.Option(None, "--model", help="Default: $LLM_MODEL."),
    ontology_db: str | None = typer.Option(None, "--ontology-db", help="Default: $ONTOLOGY_DB_URL or the local c360_ontology."),
) -> None:
    """Write a Flink SQL query for the question and print it with the attempts it took."""
    _arms(arm)
    load_cluster_env(env_file)
    factory, _, runner = make_assistants([arm], llm_url=llm_url, model=model, ontology_url=ontology_db)
    try:
        answer = factory(arm).ask(question)
    except (InfraError, LLMError) as exc:
        fail(str(exc))
    for n, attempt in enumerate(answer.attempts, 1):
        typer.echo(f"attempt {n}: {'ran' if attempt.error is None else 'failed: ' + ' '.join(attempt.error.split())[:300]}", err=True)
    typer.echo(answer.sql or "(the model gave no SQL)")
    if execute and answer.sql:
        result = runner.run(answer.sql)
        typer.echo("\n" + " | ".join(result.columns))
        for row in result.rows:
            typer.echo(" | ".join(str(v) for v in row))


@app.command("run")
def run_command(
    cases: Path = typer.Option(Path("cases.jsonl"), "--cases", help="JSONL file of questions with reference SQL."),
    arms: str = typer.Option(",".join(ARMS), "--arms", help="Comma separated: none, ddl, ontology."),
    k: int = typer.Option(3, "--k", help="Runs per case and arm."),
    env_file: Path | None = typer.Option(None, "--env-file", exists=True, dir_okay=False, help="c360 .env (Confluent settings)."),
    llm_url: str | None = typer.Option(None, "--llm-url", help="Default: $LLM_URL."),
    model: str | None = typer.Option(None, "--model", help="Default: $LLM_MODEL."),
    ontology_db: str | None = typer.Option(None, "--ontology-db", help="Default: $ONTOLOGY_DB_URL or the local c360_ontology."),
    output: Path | None = typer.Option(None, "-o", "--output", help="Write the Markdown report here (default: print)."),
    verbose: bool = typer.Option(False, "--verbose", "-v", help="Show debug logging."),
) -> None:
    """Run every case through every arm k times against Confluent Cloud and write the comparison report."""
    configure_logging(verbose)
    try:
        loaded = load_cases(cases)
    except (CasesFileError, FileNotFoundError) as exc:
        fail(str(exc))
    chosen = _arms(arms)
    if k < 1:
        fail("--k must be at least 1")
    load_cluster_env(env_file)
    factory, ontology, runner = make_assistants(chosen, llm_url=llm_url, model=model, ontology_url=ontology_db)

    def show(run: ScoredRun) -> None:
        state = "infra error" if run.infra_error else ("matches" if run.passed["matches"] else f"fails at {run.first_failure}")
        typer.echo(f"{run.case_id} / {run.arm} / run {run.run}: {state}", err=True)

    results = run_cases(loaded, chosen, k, factory, runner, ontology, progress=show)
    report = render_report(results.runs, loaded, results.skipped)
    if output:
        output.parent.mkdir(parents=True, exist_ok=True)
        output.write_text(report)
        typer.echo(f"report written to {output}", err=True)
    else:
        typer.echo(report)


@app.command("run-claude")
def run_claude_command(
    cases: Path = typer.Option(Path("cases.jsonl"), "--cases", help="JSONL file of questions with reference SQL."),
    arms: str = typer.Option(",".join(ARMS), "--arms", help="none and ddl: Claude without tools; ontology: with the skill."),
    k: int = typer.Option(1, "--k", help="Runs per case and arm."),
    model: str = typer.Option("sonnet", "--model", help="Claude model alias or id for `claude --model`."),
    env_file: Path | None = typer.Option(None, "--env-file", exists=True, dir_okay=False, help="c360 .env (Confluent settings)."),
    ontology_db: str | None = typer.Option(None, "--ontology-db", help="Default: $ONTOLOGY_DB_URL or the local c360_ontology."),
    claude_bin: str = typer.Option("claude", "--claude-bin", help="The Claude Code command."),
    output: Path | None = typer.Option(None, "-o", "--output", help="Write the Markdown report here (default: print)."),
    verbose: bool = typer.Option(False, "--verbose", "-v", help="Show debug logging."),
) -> None:
    """Run every case through every arm with Claude Code as the model, and write the comparison report."""
    configure_logging(verbose)
    try:
        loaded = load_cases(cases)
    except (CasesFileError, FileNotFoundError) as exc:
        fail(str(exc))
    chosen = _arms(arms)
    if k < 1:
        fail("--k must be at least 1")
    load_cluster_env(env_file)
    base_factory, ontology, runner = make_claude_assistants(chosen, model=model, ontology_url=ontology_db, claude_bin=claude_bin)
    built: dict = {}

    def factory(arm: str):
        built[arm] = base_factory(arm)
        return built[arm]

    def show(run: ScoredRun) -> None:
        state = "infra error" if run.infra_error else ("matches" if run.passed["matches"] else f"fails at {run.first_failure}")
        typer.echo(f"{run.case_id} / {run.arm} / run {run.run}: {state}", err=True)

    results = run_cases(loaded, chosen, k, factory, runner, ontology, progress=show)
    usage = {arm: a.usage() for arm, a in built.items() if hasattr(a, "usage")}
    report = render_report(results.runs, loaded, results.skipped) + ("\n" + render_usage(usage) if usage else "")
    if output:
        output.parent.mkdir(parents=True, exist_ok=True)
        output.write_text(report)
        typer.echo(f"report written to {output}", err=True)
    else:
        typer.echo(report)


def main() -> None:
    app()
