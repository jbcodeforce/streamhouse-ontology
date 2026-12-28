"""The comparison report: per-arm counts for each scoring layer, and per case where and why each arm failed."""
from collections import Counter

from query_assistant.cases import Case
from query_assistant.scoring import LAYERS, ScoredRun
from query_assistant.snapshot import redact

ERROR_CHARS = 400


def summarize(runs: list[ScoredRun]) -> dict[str, dict[str, tuple[int, int]]]:
    """Per arm and layer: (runs that passed, runs counted). Infrastructure errors are not counted."""
    summary: dict[str, dict[str, tuple[int, int]]] = {}
    for arm in dict.fromkeys(r.arm for r in runs):
        counted = [r for r in runs if r.arm == arm and not r.infra_error]
        summary[arm] = {layer: (sum(r.passed[layer] for r in counted), len(counted)) for layer in LAYERS}
    return summary


def _cell(passed: int, total: int) -> str:
    return "n/a" if total == 0 else f"{passed}/{total} ({round(100 * passed / total)}%)"


def _short(text: str | None) -> str:
    """One line of at most ERROR_CHARS characters."""
    text = " ".join((text or "").split())
    return text if len(text) <= ERROR_CHARS else text[:ERROR_CHARS] + "..."


def _case_section(case: Case, runs: list[ScoredRun], arms: list[str]) -> list[str]:
    lines = [f"### {case.id}", "", f"> {case.question}", "", "| arm | matches | first failure |", "| --- | --- | --- |"]
    details = []
    for arm in arms:
        counted = [r for r in runs if r.arm == arm and not r.infra_error]
        if not counted:
            continue
        failing = next((r for r in counted if r.first_failure), None)
        lines.append(f"| {arm} | {_cell(sum(r.passed['matches'] for r in counted), len(counted))} "
                     f"| {failing.first_failure if failing else '-'} |")
        if failing:
            details += [f"{arm}, run {failing.run}, failed at {failing.first_failure}: {_short(failing.error) or 'no error text'}",
                        "", "```sql", failing.sql or "(no SQL)", "```", ""]
    return lines + [""] + details


def render_report(runs: list[ScoredRun], cases: list[Case], skipped: dict[str, str] | None = None) -> str:
    """Markdown report. Secrets found in the environment are scrubbed from the whole text."""
    summary = summarize(runs)
    arms = list(summary)
    lines = ["# QueryAssistant: with and without the ontology", "",
             f"{len(cases)} cases, up to {max(Counter((r.case_id, r.arm) for r in runs).values(), default=0)} runs per case and arm. "
             "Each cell counts the runs whose final query passed the layer.", "",
             "## Results", "", "| arm | " + " | ".join(LAYERS) + " |", "| --- |" + " --- |" * len(LAYERS)]
    for arm in arms:
        lines.append(f"| {arm} | " + " | ".join(_cell(*summary[arm][layer]) for layer in LAYERS) + " |")
    infra = Counter(r.arm for r in runs if r.infra_error)
    if infra:
        lines += ["", "Infrastructure errors, not counted above: " + ", ".join(f"{arm}: {n}" for arm, n in infra.items())]
    lines += ["", "## Cases", ""]
    for case in cases:
        case_runs = [r for r in runs if r.case_id == case.id]
        if case_runs:
            lines += _case_section(case, case_runs, arms)
    if skipped:
        lines += ["## Skipped cases", ""] + [f"- {case_id}: {_short(reason)}" for case_id, reason in skipped.items()] + [""]
    return redact("\n".join(lines))


def render_usage(usage: dict[str, dict]) -> str:
    """Markdown table of what Claude did per arm: calls, tool calls, calls that used the skill, and the cost."""
    lines = ["## Claude usage", "", "| arm | calls | tool calls | skill used | cost |", "| --- | --- | --- | --- | --- |"]
    for arm, u in usage.items():
        lines.append(f"| {arm} | {u['calls']} | {u['tool_calls']} | {u['skill_used']} | ${u['cost_usd']:.2f} |")
    return "\n".join(lines) + "\n"
