"""Interactive human review of enrichment suggestions: approve, reject, edit, approve all the rest, or stop."""
import copy
from collections.abc import Callable

from streamhouse_ontology.enrichment.context import OntologyIndex, Table
from streamhouse_ontology.enrichment.metrics_agent import metric_problem
from streamhouse_ontology.enrichment.models import Suggestion
from streamhouse_ontology.ontology.models import Ontology

ACTION_PROMPT = "Approve? [y]es / [n]o / [e]dit / [a]ll rest / [s]kip rest: "


# Render a suggestion in plain words so a human can decide whether to approve it.
def describe_suggestion(s: Suggestion) -> tuple[str, list[str]]:
    """A one-line title and the detail lines (content, then the reasoning) that show a suggestion to a human."""
    d = s.detail
    if s.type == "join":
        title = f"join: {s.entity} -> {d['target']}"
        lines = [" AND ".join(f"{s.entity}.{a} = {d['target']}.{b}" for a, b in d["keys"])]
    elif s.type == "synonym":
        title = f"synonym: {s.entity if d['table'] is None else d['table'] + '.' + s.entity}"
        lines = []
        if d["description"]:
            lines.append(f"description: {d['original_description'] or '(none)'} -> {d['description']}")
        if d["synonyms"]:
            lines.append(f"synonyms: {', '.join(d['synonyms'])}")
    else:
        title = f"metric on {s.entity}: {d['name']}"
        lines = [f"definition: {d['definition']}"]
        if d["description"]:
            lines.append(f"description: {d['description']}")
        if d["dimensions"]:
            lines.append(f"group by: {', '.join(d['dimensions'])}")
    if s.reasoning:
        lines.append(f"why: {s.reasoning}")
    return title, lines


class InteractiveReviewer:
    """Walks through suggestions one by one and returns the ones the human approved (edited or not).

    `a` approves this suggestion and every one after it, unedited. Ctrl-D, Ctrl-C or `s` end the review and keep what was approved so far. Edits are checked against the
    ontology (given, or loaded from `storage` when first needed); without either they are taken as typed.
    `input_fn` and `output` default to input() and print().
    """

    # Set up the reviewer with injectable input and output so it can be tested without a terminal.
    def __init__(self, storage=None, ontology: Ontology | None = None,
                 input_fn: Callable[[str], str] | None = None, output: Callable[[str], None] = print):
        self.storage = storage
        self._ontology = ontology
        self._index: OntologyIndex | None = None
        self._ask = input_fn or (lambda prompt: input(prompt))  # looked up at call time, so input() can be patched
        self._out = output

    # Let a human approve, edit or reject each suggestion so nothing is stored unreviewed.
    def review_suggestions(self, suggestions: dict[str, list[Suggestion]]) -> list[Suggestion]:
        items = [s for group in suggestions.values() for s in group]
        if not items:
            self._out("nothing to review")
            return []
        approved: list[Suggestion] = []
        try:
            for n, suggestion in enumerate(items, 1):
                self._show(n, len(items), suggestion)
                while True:
                    choice = self._ask(ACTION_PROMPT).strip().lower()
                    if choice == "y":
                        approved.append(suggestion)
                    elif choice == "e":
                        approved.append(self._edit(suggestion))
                    elif choice == "a":
                        approved.extend(items[n - 1:])
                        return approved
                    elif choice == "s":
                        return approved
                    elif choice != "n":
                        self._out("Please answer y, n, e, a or s.")
                        continue
                    break
        except (EOFError, KeyboardInterrupt):
            self._out("\nreview stopped; keeping what was approved so far")
        return approved

    # --- display --------------------------------------------------------------------------

    # Print one suggestion with its position and confidence for the reviewer.
    def _show(self, n: int, total: int, s: Suggestion) -> None:
        title, lines = describe_suggestion(s)
        self._out("")
        self._out(f"[{n}/{total}] {title}   (confidence {s.confidence:.2f})")
        for line in lines:
            self._out(f"    {line}")

    # --- editing --------------------------------------------------------------------------

    # Look up the table an edit refers to, loading the ontology lazily, so edits can be validated.
    def _table(self, name: str) -> Table | None:
        """The table to check edits against, or None when there is no ontology to check with."""
        if self._index is None:
            ontology = self._ontology or (self.storage.load_ontology() if self.storage is not None else None)
            if ontology is None:
                return None
            self._index = OntologyIndex(ontology)
        return self._index.table(name)

    # Let the reviewer correct a suggestion without changing the original, and flag it as edited.
    def _edit(self, original: Suggestion) -> Suggestion:
        """Prompt for each editable field (Enter keeps it); returns a copy, marked `edited` if anything changed."""
        s = copy.deepcopy(original)
        d = s.detail
        if s.type == "join":
            d["keys"] = self._prompt_keys(s)
        elif s.type == "synonym":
            d["description"] = self._prompt("description", d["description"] or "") or None
            d["synonyms"] = self._prompt_list("synonyms (comma separated)", d["synonyms"], None)
        else:
            table = self._table(s.entity)
            d["name"] = self._prompt("name", d["name"])
            d["description"] = self._prompt("description", d["description"])
            d["definition"] = self._prompt("definition", d["definition"],
                                           lambda v: table and metric_problem(table, v))
            d["dimensions"] = self._prompt_list("dimensions (comma separated)", d["dimensions"],
                                                lambda items: self._unknown(table, items, "dimension"))
        if s.detail != original.detail:
            s.detail["edited"] = True
        return s

    # Ask for one field value, re-asking until the answer is blank or valid.
    def _prompt(self, label: str, current: str, check: Callable[[str], str | None] | None = None) -> str:
        """Ask for one field until the answer is blank (keep) or passes `check` (which returns a problem or None)."""
        while True:
            answer = self._ask(f"{label} [{current}]: ").strip()
            if not answer:
                return current
            problem = check(answer) if check else None
            if not problem:
                return answer
            self._out(f"  {problem}")

    # Ask for a comma-separated list field, re-asking until the answer is blank or valid.
    def _prompt_list(self, label: str, current: list[str], check) -> list[str]:
        while True:
            answer = self._ask(f"{label} [{', '.join(current)}]: ").strip()
            if not answer:
                return current
            items = [item.strip() for item in answer.split(",") if item.strip()]
            problem = check(items) if check else None
            if not problem:
                return items
            self._out(f"  {problem}")

    # Report dimension names that are not columns of the table, so edits cannot introduce bad ones.
    @staticmethod
    def _unknown(table: Table | None, names: list[str], what: str) -> str | None:
        if table is None:
            return None
        missing = [n for n in names if table.column(n) is None]
        return f"unknown {what} {', '.join(repr(m) for m in missing)} in table '{table.name}'" if missing else None

    # Ask for corrected join keys and check them against both tables' columns.
    def _prompt_keys(self, s: Suggestion) -> list[list[str]]:
        source, target = self._table(s.entity), self._table(s.detail["target"])
        current = ", ".join(f"{a}={b}" for a, b in s.detail["keys"])
        while True:
            answer = self._ask(f"keys (source_column=target_column, ...) [{current}]: ").strip()
            if not answer:
                return s.detail["keys"]
            pairs = [tuple(part.strip() for part in item.split("=")) for item in answer.split(",") if item.strip()]
            if not pairs or any(len(p) != 2 or not all(p) for p in pairs):
                self._out("  write the keys as source_column=target_column, separated by commas")
                continue
            keys, problem = [], None
            for left, right in pairs:
                lc, rc = source.column(left) if source else None, target.column(right) if target else None
                if source and lc is None:
                    problem = f"unknown column '{left}' in table '{source.name}'"
                elif target and rc is None:
                    problem = f"unknown column '{right}' in table '{target.name}'"
                keys.append([lc.name if lc else left, rc.name if rc else right])
            if problem is None:
                return keys
            self._out(f"  {problem}")
