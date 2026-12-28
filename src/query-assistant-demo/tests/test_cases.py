"""The cases file is the test data: loading it must fail loudly and say where."""
import json
from pathlib import Path

import pytest

from query_assistant.cases import Case, CasesFileError, load_cases

FIXTURE = Path(__file__).parent / "fixtures" / "cases_ok.jsonl"
VALID = {"id": "a", "question": "q?", "tags": [], "params": {}, "reference_sql": "SELECT 1",
         "expect_tables": ["t"], "compare": "scalar"}


def write(tmp_path, *objects) -> Path:
    path = tmp_path / "cases.jsonl"
    path.write_text("\n".join(json.dumps(o) if isinstance(o, dict) else o for o in objects))
    return path


def test_load_cases_reads_jsonl():
    cases = load_cases(FIXTURE)
    assert [c.id for c in cases] == ["avg_tx_per_month", "customer_count"]
    assert isinstance(cases[0], Case) and cases[0].tolerance == 0.01 and cases[1].tolerance == 0
    assert cases[0].expect_tables == ["src_transactions"] and cases[0].tags == ["hero"]


def test_params_are_substituted_in_question_and_reference():
    hero = load_cases(FIXTURE)[0]
    assert hero.question == "What is the average number of transactions per month for customer C1?"
    assert hero.reference_sql == "SELECT AVG(n) FROM t WHERE customer_id = 'C1'"


def test_missing_field_names_line_and_field(tmp_path):
    bad = {k: v for k, v in VALID.items() if k != "reference_sql"}
    with pytest.raises(CasesFileError, match=r"line 2.*reference_sql"):
        load_cases(write(tmp_path, VALID, bad))


def test_duplicate_ids_rejected(tmp_path):
    with pytest.raises(CasesFileError, match=r"duplicate.*'a'"):
        load_cases(write(tmp_path, VALID, VALID))


def test_unknown_compare_rejected(tmp_path):
    with pytest.raises(CasesFileError, match="compare"):
        load_cases(write(tmp_path, {**VALID, "compare": "fuzzy"}))


def test_unresolved_placeholder_rejected(tmp_path):
    with pytest.raises(CasesFileError, match=r"customer_id"):
        load_cases(write(tmp_path, {**VALID, "question": "for {customer_id}?"}))


def test_invalid_json_names_the_line(tmp_path):
    with pytest.raises(CasesFileError, match="line 1"):
        load_cases(write(tmp_path, "{not json"))


def test_empty_file_rejected(tmp_path):
    with pytest.raises(CasesFileError, match="no cases"):
        load_cases(write(tmp_path, "# only a comment"))
