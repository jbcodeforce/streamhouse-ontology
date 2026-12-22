import pytest
import typer
from dotenv import dotenv_values

from streamhouse_ontology.cli.common import db_url_from_env, resolve_db_url


@pytest.fixture(autouse=True)
def clean_environment(monkeypatch, tmp_path):
    for name in ("DATABASE_URL", "ONTOLOGY_DB_URL"):
        monkeypatch.setenv(name, "")  # registers the variable, so whatever load_dotenv sets is removed after the test
        monkeypatch.delenv(name)
    monkeypatch.chdir(tmp_path)  # no .env file above


def test_the_database_url_is_the_argument_then_ontology_db_url_then_database_url(monkeypatch):
    monkeypatch.setenv("DATABASE_URL", "postgresql://app/c360db")
    assert db_url_from_env(None) == "postgresql://app/c360db"
    monkeypatch.setenv("ONTOLOGY_DB_URL", "postgresql://pg/ontology")
    assert db_url_from_env(None) == "postgresql://pg/ontology"  # the app's DATABASE_URL must not capture a build
    assert db_url_from_env("postgresql://explicit/db") == "postgresql://explicit/db"


def test_no_database_url_is_none_here_and_an_error_in_resolve():
    assert db_url_from_env(None) is None
    with pytest.raises(typer.Exit):
        resolve_db_url(None, None)


def test_resolve_reads_an_env_file_and_prefers_ontology_db_url_in_it(tmp_path):
    env_file = tmp_path / "x.env"
    env_file.write_text("DATABASE_URL=postgresql://app/c360db\nONTOLOGY_DB_URL=postgresql://pg/ontology\n")
    assert resolve_db_url(None, env_file) == "postgresql://pg/ontology"


def test_an_existing_variable_wins_over_the_env_file(tmp_path, monkeypatch):
    monkeypatch.setenv("ONTOLOGY_DB_URL", "postgresql://shell/db")
    env_file = tmp_path / "x.env"
    env_file.write_text("ONTOLOGY_DB_URL=postgresql://file/db\n")
    assert resolve_db_url(None, env_file) == "postgresql://shell/db"


def test_the_env_example_lists_the_settings_the_tools_read():
    """.env.example is the documentation of the local .env; keep it in step with the variables the code reads."""
    from pathlib import Path
    example = dotenv_values(Path(__file__).resolve().parents[1] / ".env.example")
    assert {"ONTOLOGY_DB_URL", "EMBEDDING_URL", "EMBEDDING_MODEL", "EMBEDDING_API_KEY",
            "LLM_URL", "LLM_MODEL", "LLM_API_KEY"} <= set(example)
    assert not any(name.startswith(("FLINK_", "SCHEMA_REGISTRY_", "CLOUD_")) for name in example)  # those come from the c360 .env
