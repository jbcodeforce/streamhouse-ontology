import json

import pytest

from streamhouse_ontology.agent.golden import GoldenFileError, check_golden_query, load_golden_queries, run_golden_queries

JOIN_SQL = "SELECT o.order_id, c.email FROM orders o JOIN customers c ON o.customer_id = c.customer_id"


def query(sql=JOIN_SQL, **extra):
    return {"id": "q", "description": "a query", "sql": sql, **extra}


def check(tools, q, strict=False):
    result = check_golden_query(tools, q, strict)
    json.dumps(result)
    return result


def has(messages, *fragments):
    return any(all(f in m for f in fragments) for m in messages)


def test_valid_query_with_matching_columns_and_references_passes(tools):
    r = check(tools, query(expected_columns=["order_id", "email"], entity_references=["orders", "customers"]))
    assert r == {"id": "q", "description": "a query", "passed": True, "errors": [], "warnings": []}


def test_syntax_error_fails(tools):
    r = check(tools, query("SELECT FROM WHERE ((("))
    assert r["passed"] is False and has(r["errors"], "syntax")


def test_warnings_pass_by_default_and_fail_in_strict_mode(tools):
    q = query("SELECT o.discount FROM orders o")
    assert check(tools, q)["passed"] is True and has(check(tools, q)["warnings"], "discount")
    strict = check(tools, q, strict=True)
    assert strict["passed"] is False and has(strict["warnings"], "discount")


def test_an_entity_reference_missing_from_the_ontology_fails(tools):
    r = check(tools, query(entity_references=["orders", "shipments"]))
    assert r["passed"] is False and has(r["errors"], "shipments", "not in the ontology")


def test_expected_columns_must_match_in_order_ignoring_case(tools):
    assert check(tools, query(expected_columns=["ORDER_ID", "Email"]))["passed"] is True
    r = check(tools, query(expected_columns=["email", "order_id"]))
    assert r["passed"] is False and has(r["errors"], "expected columns", "email", "order_id")


def test_aliases_and_expressions_count_by_their_output_name(tools):
    q = query("SELECT customer_id, SUM(amount) AS revenue FROM orders GROUP BY customer_id",
              expected_columns=["customer_id", "revenue"])
    assert check(tools, q)["passed"] is True


def test_insert_into_select_is_checked_on_its_select(tools):
    q = query("INSERT INTO enriched SELECT o.order_id AS id FROM orders o", expected_columns=["id"])
    assert check(tools, q)["passed"] is True


def test_expected_columns_cannot_be_verified_for_select_star_and_that_is_a_warning(tools):
    r = check(tools, query("SELECT * FROM orders", expected_columns=["order_id"]))
    assert r["passed"] is True and has(r["warnings"], "expected_columns", "*")


def test_id_and_description_default_sensibly(tools):
    r = check_golden_query(tools, {"sql": "SELECT 1"})
    assert r["id"] == "" and r["description"] == ""


def test_run_golden_queries_runs_them_all_in_order(tools):
    results = run_golden_queries(tools, [query(), query("SELECT FROM WHERE ((("), query("SELECT 1")])
    assert [r["passed"] for r in results] == [True, False, True]


# --- the file -----------------------------------------------------------------------------

def write(tmp_path, content):
    f = tmp_path / "golden.json"
    f.write_text(content if isinstance(content, str) else json.dumps(content))
    return f


def test_load_golden_queries_reads_a_json_list(tmp_path):
    queries = load_golden_queries(write(tmp_path, [query()]))
    assert queries[0]["sql"] == JOIN_SQL


def test_load_assigns_ids_to_queries_without_one(tmp_path):
    queries = load_golden_queries(write(tmp_path, [{"sql": "SELECT 1"}, {"id": "x", "sql": "SELECT 2"}]))
    assert [q["id"] for q in queries] == ["query_1", "x"]


@pytest.mark.parametrize(
    "content,fragment",
    [("{not json", "not valid JSON"), ('{"sql": "SELECT 1"}', "list"), ('["SELECT 1"]', "query 1"),
     ('[{"id": "a"}]', "'sql'"), ('[{"sql": 3}]', "'sql'")],
)
def test_load_rejects_malformed_files_with_a_clear_message(tmp_path, content, fragment):
    with pytest.raises(GoldenFileError, match=fragment):
        load_golden_queries(write(tmp_path, content))


def test_load_of_a_missing_file_is_a_golden_file_error(tmp_path):
    with pytest.raises(GoldenFileError, match="cannot read"):
        load_golden_queries(tmp_path / "nope.json")
