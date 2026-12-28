"""The cases file: English business questions, each with the reference SQL that defines the right answer.

One JSON object per line; blank lines and lines starting with `#` are ignored. `{name}` placeholders in
`question` and `reference_sql` are filled from `params`, so a case can be pointed at another customer.
"""
import json
import re
from dataclasses import dataclass
from pathlib import Path
from typing import Literal

COMPARE_MODES = ("scalar", "rows")
_REQUIRED = ("id", "question", "reference_sql", "expect_tables", "compare")
_PLACEHOLDER = re.compile(r"\{(\w+)\}")


class CasesFileError(ValueError):
    """The cases file is malformed; the message names the line and the field."""


@dataclass(frozen=True)
class Case:
    id: str
    question: str
    reference_sql: str
    expect_tables: list[str]
    compare: Literal["scalar", "rows"]
    tags: list[str]
    params: dict[str, str | int]
    tolerance: float = 0.01


def _fill(text: str, params: dict, where: str) -> str:
    """Substitute {name} placeholders from params; an unknown name is an error, other braces are left alone."""
    def replace(match: re.Match) -> str:
        if match.group(1) not in params:
            raise CasesFileError(f"{where}: placeholder {{{match.group(1)}}} has no value in params")
        return str(params[match.group(1)])
    return _PLACEHOLDER.sub(replace, text)


def _parse(line_no: int, raw: str, path: Path) -> Case:
    """Build one Case from a JSON line, validating required fields and the compare mode."""
    where = f"{path.name} line {line_no}"
    try:
        data = json.loads(raw)
    except json.JSONDecodeError as exc:
        raise CasesFileError(f"{where}: invalid JSON ({exc.msg})") from None
    if not isinstance(data, dict):
        raise CasesFileError(f"{where}: expected a JSON object")
    for field in _REQUIRED:
        if field not in data:
            raise CasesFileError(f"{where}: missing field '{field}'")
    if data["compare"] not in COMPARE_MODES:
        raise CasesFileError(f"{where}: compare must be one of {COMPARE_MODES}, got {data['compare']!r}")
    params = data.get("params", {})
    return Case(
        id=data["id"], question=_fill(data["question"], params, where),
        reference_sql=_fill(data["reference_sql"], params, where), expect_tables=list(data["expect_tables"]),
        compare=data["compare"], tags=list(data.get("tags", [])), params=params,
        tolerance=float(data.get("tolerance", 0.01)),
    )


def load_cases(path: Path) -> list[Case]:
    """Read and validate every case in the file."""
    path = Path(path)
    cases: list[Case] = []
    for line_no, raw in enumerate(path.read_text().splitlines(), 1):
        if not raw.strip() or raw.lstrip().startswith("#"):
            continue
        case = _parse(line_no, raw, path)
        if any(c.id == case.id for c in cases):
            raise CasesFileError(f"{path.name} line {line_no}: duplicate case id '{case.id}'")
        cases.append(case)
    if not cases:
        raise CasesFileError(f"{path.name}: no cases found")
    return cases
