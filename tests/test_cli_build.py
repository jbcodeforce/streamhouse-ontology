import json

import psycopg
import pytest
import requests
from typer.testing import CliRunner

from streamhouse_ontology.cli.build import app
from streamhouse_ontology.embedding.pipeline import EmbeddingPipeline
from streamhouse_ontology.storage import db
from streamhouse_ontology.storage.queries import StorageLayer
from tests.fakes import FakeEncoder

runner = CliRunner()


@pytest.fixture(autouse=True)
def clean_environment(monkeypatch, tmp_path):
    for var in ("DATABASE_URL", "SCHEMA_REGISTRY_URL", "SCHEMA_REGISTRY_API_KEY", "SCHEMA_REGISTRY_API_SECRET"):
        monkeypatch.delenv(var, raising=False)
    monkeypatch.chdir(tmp_path)  # no .env file


@pytest.fixture
def fake_model(mocker):
    """Replace the served embedding model with the fake encoder; returns the mock of the class."""
    return mocker.patch("streamhouse_ontology.cli.build.EmbeddingPipeline",
                        side_effect=lambda: EmbeddingPipeline(encoder=FakeEncoder()))


def build(sources, db_url=None, *args):
    argv = ["--dbt-path", str(sources["dbt"]), "--flink-sql", str(sources["sql"])]
    if db_url:
        argv += ["--db-url", db_url]
    return runner.invoke(app, [*argv, *args])


def stored(db_url):
    conn = psycopg.connect(db_url, autocommit=True)
    try:
        return StorageLayer(conn).load_ontology()
    finally:
        conn.close()


def names(ontology, type_="EntityType"):
    return sorted(e.name for e in ontology.entities if e.type == type_)


def test_a_missing_embedding_endpoint_stops_the_build_before_anything_is_written(sample_sources, db_url):
    result = build(sample_sources, db_url)  # embeddings requested, EMBEDDING_URL not set, no local fallback
    assert result.exit_code == 1 and "EMBEDDING_URL" in result.output and "Traceback" not in result.output
    conn = psycopg.connect(db_url, autocommit=True)
    assert conn.execute("SELECT count(*) FROM information_schema.tables WHERE table_name = 'ontology_entities'"
                        ).fetchone()[0] == 0
    conn.close()


def test_the_embedding_endpoint_is_not_needed_for_no_embeddings_or_a_dry_run(sample_sources, db_url):
    assert build(sample_sources, db_url, "--no-embeddings").exit_code == 0
    assert build(sample_sources, None, "--dry-run").exit_code == 0


def test_dry_run_extracts_and_merges_without_touching_a_database(sample_sources):
    result = build(sample_sources, None, "--dry-run")
    assert result.exit_code == 0, result.output
    assert "dbt: " in result.output and "flink: " in result.output
    assert "merged: " in result.output and "warnings: 0" in result.output
    assert "dry run" in result.output


def test_build_stores_the_merged_ontology(sample_sources, db_url, fake_model):
    result = build(sample_sources, db_url, "--no-embeddings")
    assert result.exit_code == 0, result.output

    ontology = stored(db_url)
    assert names(ontology) == ["customers", "orders", "summary"]  # dbt's orders and Flink's orders are one entity
    (orders,) = [e for e in ontology.entities if e.name == "orders"]
    assert orders.id == "dbt:orders" and orders.description == "Orders"
    assert ontology.flink_metadata[orders.id].event_time_column == "ts"


def test_build_embeds_every_entity_unless_told_not_to(sample_sources, db_url, fake_model):
    assert build(sample_sources, db_url).exit_code == 0
    conn = psycopg.connect(db_url, autocommit=True)
    assert conn.execute("SELECT count(*) FROM ontology_embeddings").fetchone()[0] == len(stored(db_url).entities)
    conn.close()
    assert "embedded" in build(sample_sources, db_url).output

    fake_model.reset_mock()
    assert build(sample_sources, db_url, "--no-embeddings").exit_code == 0
    fake_model.assert_not_called()


def test_rebuilding_is_idempotent(sample_sources, db_url):
    build(sample_sources, db_url, "--no-embeddings")
    first = stored(db_url)
    assert build(sample_sources, db_url, "--no-embeddings").exit_code == 0
    again = stored(db_url)
    assert (len(again.entities), len(again.relationships)) == (len(first.entities), len(first.relationships))


def test_a_partial_build_keeps_what_earlier_builds_stored_unless_replace_is_given(sample_sources, db_url):
    build(sample_sources, db_url, "--no-embeddings")
    only_dbt = ["--dbt-path", str(sample_sources["dbt"]), "--db-url", db_url, "--no-embeddings"]

    assert runner.invoke(app, only_dbt).exit_code == 0
    assert "summary" in names(stored(db_url))

    result = runner.invoke(app, [*only_dbt, "--replace"])
    assert result.exit_code == 0, result.output
    assert names(stored(db_url)) == ["orders"]


def test_schema_registry_subjects_are_merged_through_the_topic(sample_sources, db_url, mocker):
    response = mocker.Mock()
    response.json.return_value = {"schema": json.dumps({"type": "record", "name": "Order", "fields": [
        {"name": "order_id", "type": "long"}, {"name": "amount", "type": "double"}]})}
    mocker.patch("requests.get", return_value=response)

    result = build(sample_sources, db_url, "--no-embeddings", "--schema-subject", "orders-value",
                   "--registry-url", "http://sr")
    assert result.exit_code == 0, result.output
    assert "schema_registry: " in result.output

    ontology = stored(db_url)
    assert "Order" not in names(ontology)  # the record merged into orders (Flink topic 'orders')
    assert "amount" in names(ontology, "ValueType")


def test_no_sources_is_an_error(db_url):
    result = runner.invoke(app, ["--db-url", db_url])
    assert result.exit_code == 1 and "no sources" in result.output


def test_missing_database_url_is_an_error_unless_dry_run(sample_sources):
    result = build(sample_sources)
    assert result.exit_code == 1 and "DATABASE_URL" in result.output and "Traceback" not in result.output


def test_database_url_can_come_from_the_environment(sample_sources, db_url):
    argv = ["--dbt-path", str(sample_sources["dbt"]), "--no-embeddings"]
    result = runner.invoke(app, argv, env={"DATABASE_URL": db_url})
    assert result.exit_code == 0, result.output


def test_unreachable_database_fails_cleanly(sample_sources):
    result = build(sample_sources, "postgresql://nope:nope@localhost:1/nope", "--no-embeddings")
    assert result.exit_code == 1
    assert "cannot connect" in result.output and "Traceback" not in result.output
    assert "nope:nope" not in result.output  # the URL's password is never echoed


def test_registry_failure_stops_before_anything_is_written(sample_sources, db_url, mocker):
    mocker.patch("requests.get", side_effect=requests.ConnectionError("refused"))
    result = build(sample_sources, db_url, "--no-embeddings", "--schema-subject", "orders-value",
                   "--registry-url", "http://sr")
    assert result.exit_code == 1 and "Schema Registry" in result.output
    conn = psycopg.connect(db_url, autocommit=True)
    assert conn.execute("SELECT count(*) FROM information_schema.tables WHERE table_name = 'ontology_entities'"
                        ).fetchone()[0] == 0
    conn.close()


def test_missing_registry_url_for_subjects_is_an_error(sample_sources, db_url):
    result = build(sample_sources, db_url, "--no-embeddings", "--schema-subject", "orders-value")
    assert result.exit_code == 1 and "SCHEMA_REGISTRY_URL" in result.output


def test_builder_warnings_are_reported_without_failing_the_build(tmp_path):
    sql = tmp_path / "cycle.sql"
    sql.write_text("INSERT INTO x SELECT 1 FROM a JOIN b ON a.k = b.k;\n"
                   "INSERT INTO y SELECT 1 FROM b JOIN c ON b.k = c.k;\n"
                   "INSERT INTO z SELECT 1 FROM c JOIN a ON c.k = a.k;")
    result = runner.invoke(app, ["--flink-sql", str(sql), "--dry-run"])
    assert result.exit_code == 0, result.output
    assert "warnings: 1" in result.output and "cycle" in result.output


def test_flink_sql_can_be_given_several_times_and_as_a_directory(sample_sources, tmp_path):
    extra = tmp_path / "more"
    extra.mkdir()
    (extra / "x.sql").write_text("CREATE TABLE extra_table (a INT) WITH ('topic'='extra_table');")
    result = runner.invoke(app, ["--flink-sql", str(sample_sources["sql"]), "--flink-sql", str(extra), "--dry-run"])
    assert result.exit_code == 0, result.output
    # orders + 3 columns + summary + customers = 6 from the sample file, extra_table + its column = 2 more
    assert "flink: 8 entities" in result.output


def test_confluent_cloud_defaults_flag_fills_event_time_where_none_is_declared(sample_sources, db_url, fake_model):
    result = build(sample_sources, db_url, "--no-embeddings", "--confluent-cloud-defaults")
    assert result.exit_code == 0, result.output
    ontology = stored(db_url)
    tables = {e.id: e.name for e in ontology.entities if e.type == "EntityType"}
    assert set(ontology.flink_metadata) == set(tables)
    by_name = {tables[i]: m for i, m in ontology.flink_metadata.items()}
    assert by_name["orders"].event_time_column == "ts"  # declared in the Flink SQL: kept
    assert by_name["customers"].event_time_column == "$rowtime"
    assert by_name["customers"].watermark_strategy == "SOURCE_WATERMARK()"


def test_without_the_flag_tables_keep_no_event_time(sample_sources, db_url, fake_model):
    assert build(sample_sources, db_url, "--no-embeddings").exit_code == 0
    metadata = stored(db_url).flink_metadata
    assert "$rowtime" not in {m.event_time_column for m in metadata.values()}


def test_build_reads_changelog_mode_and_watermark_declared_in_dbt(sample_sources, db_url, fake_model):
    models = sample_sources["dbt"] / "models"
    (models / "s.yml").write_text(
        "version: 2\nmodels:\n  - name: orders\n    description: Orders\n"
        "    constraints:\n      - type: custom\n        expression: \"WATERMARK FOR ts AS ts - INTERVAL '7' SECOND\"\n"
        "  - name: customers\n")
    (models / "customers.sql").write_text("{{ config(with={'changelog.mode': 'upsert'}) }}\nselect 1 as customer_id")
    assert build(sample_sources, db_url, "--no-embeddings", "--confluent-cloud-defaults").exit_code == 0
    ontology = stored(db_url)
    by_name = {e.name: ontology.flink_metadata[e.id] for e in ontology.entities if e.id in ontology.flink_metadata}
    assert by_name["customers"].changelog_mode == "upsert"
    assert by_name["customers"].event_time_column == "$rowtime"  # nothing declared: Confluent Cloud default
    assert by_name["orders"].watermark_strategy == "ts - INTERVAL '7' SECOND"  # dbt beats the Flink DDL's 1 second


# --- what `streamhouse-extract` used to show: the extraction as JSON, no database -----------------------

def test_json_prints_the_merged_ontology_with_flink_metadata_and_only_json_on_stdout(sample_sources):
    result = build(sample_sources, None, "--dry-run", "--json")
    assert result.exit_code == 0, result.output
    data = json.loads(result.stdout)
    assert {e["name"] for e in data["entities"] if e["type"] == "EntityType"} >= {"orders", "customers"}
    assert data["relationships"]
    assert {"event_time_column", "changelog_mode", "topic_name"} <= set(next(iter(data["flink_metadata"].values())))
    assert "dry run" in result.stderr and "merged: " in result.stderr  # the summary moves to stderr


def test_json_carries_the_streaming_semantics_declared_in_dbt(tmp_path):
    root = tmp_path / "proj"
    (root / "models").mkdir(parents=True)
    (root / "dbt_project.yml").write_text("name: p\n")
    (root / "models" / "schema.yml").write_text(
        "models:\n  - name: orders\n    columns:\n      - name: id\n        constraints:\n          - type: primary_key\n")
    (root / "models" / "orders.sql").write_text("{{ config(with={'changelog.mode': 'upsert'}) }}\nselect 1 as id")
    result = runner.invoke(app, ["--dbt-path", str(root), "--dry-run", "--json"])
    assert result.exit_code == 0, result.output
    meta = json.loads(result.stdout)["flink_metadata"]["dbt:orders"]
    assert meta["changelog_mode"] == "upsert" and meta["primary_key"] == ["id"] and meta["topic_name"] == "orders"


def test_output_writes_the_json_to_a_file_and_still_prints_the_summary(sample_sources, tmp_path):
    out = tmp_path / "out" / "ontology.json"
    result = build(sample_sources, None, "--dry-run", "-o", str(out))
    assert result.exit_code == 0, result.output
    assert json.loads(out.read_text())["entities"]
    assert "merged: " in result.stdout and str(out) in result.stdout


def test_json_works_for_a_single_source(sample_sources):
    result = runner.invoke(app, ["--flink-sql", str(sample_sources["sql"]), "--dry-run", "--json"])
    assert result.exit_code == 0, result.output
    assert json.loads(result.stdout)["entities"]


def test_a_directory_without_dbt_project_fails_cleanly(tmp_path):
    result = runner.invoke(app, ["--dbt-path", str(tmp_path), "--dry-run"])
    assert result.exit_code == 1 and "dbt_project.yml" in result.output and "Traceback" not in result.output


def test_a_directory_without_sql_files_fails_cleanly(tmp_path):
    result = runner.invoke(app, ["--flink-sql", str(tmp_path), "--dry-run"])
    assert result.exit_code == 1 and "no .sql files" in result.output


AVRO = {"type": "record", "name": "Order", "fields": [{"name": "id", "type": "long"}]}


@pytest.fixture
def registry(mocker):
    response = mocker.Mock()
    response.json.return_value = {"schema": json.dumps(AVRO)}
    return mocker.patch("requests.get", return_value=response)


def test_registry_url_and_credentials_come_from_the_environment(registry):
    env = {"SCHEMA_REGISTRY_URL": "http://env-sr", "SCHEMA_REGISTRY_API_KEY": "k", "SCHEMA_REGISTRY_API_SECRET": "s"}
    result = runner.invoke(app, ["--schema-subject", "orders-value", "--dry-run"], env=env)
    assert result.exit_code == 0, result.output
    assert registry.call_args[0][0] == "http://env-sr/subjects/orders-value/versions/latest"
    assert registry.call_args[1]["auth"] == ("k", "s")


def test_registry_settings_can_come_from_an_env_file(registry, tmp_path):
    env_file = tmp_path / "creds.env"
    env_file.write_text("SCHEMA_REGISTRY_URL=http://file-sr\nSCHEMA_REGISTRY_API_KEY=fk\nSCHEMA_REGISTRY_API_SECRET=fs\n")
    result = runner.invoke(app, ["--schema-subject", "orders-value", "--env-file", str(env_file), "--dry-run"])
    assert result.exit_code == 0, result.output
    assert registry.call_args[0][0].startswith("http://file-sr/") and registry.call_args[1]["auth"] == ("fk", "fs")


def test_several_registry_subjects_are_fetched_in_one_run(registry):
    result = runner.invoke(app, ["--schema-subject", "orders-value", "--schema-subject", "customers-value",
                                 "--registry-url", "http://sr", "--dry-run", "--json"])
    assert result.exit_code == 0, result.output
    ids = [e["id"] for e in json.loads(result.stdout)["entities"] if e["type"] == "EntityType"]
    assert ids == ["schema_registry:orders-value", "schema_registry:customers-value"] and registry.call_count == 2


def test_an_unknown_registry_subject_fails_cleanly(registry, mocker):
    registry.return_value.raise_for_status.side_effect = requests.HTTPError(response=mocker.Mock(status_code=404))
    result = runner.invoke(app, ["--schema-subject", "nope-value", "--registry-url", "http://sr", "--dry-run"])
    assert result.exit_code == 1 and "nope-value" in result.output and "not found" in result.output
    assert "Traceback" not in result.output


def test_db_name_creates_the_database_and_builds_into_it(sample_sources, db_url):
    name = "ontology_db_name_test"
    admin = psycopg.connect(db_url, autocommit=True)
    admin.execute(f"DROP DATABASE IF EXISTS {name}")
    try:
        result = build(sample_sources, db_url, "--no-embeddings", "--db-name", name)
        assert result.exit_code == 0, result.output
        assert f"created database {name}" in result.output
        assert stored(db.with_database(db_url, name)).entities
        again = build(sample_sources, db_url, "--no-embeddings", "--db-name", name)
        assert again.exit_code == 0 and "created database" not in again.output
    finally:
        admin.execute(f"DROP DATABASE IF EXISTS {name}")
        admin.close()
