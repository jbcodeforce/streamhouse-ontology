"""Opt-in: the c360 ontology stored in `c360_ontology` (run scripts/build_c360_ontology.sh first)."""
import os

import pytest

from query_assistant.ontology_db import DEFAULT_URL, open_ontology

pytestmark = pytest.mark.skipif(os.environ.get("RUN_LIVE") != "1", reason="set RUN_LIVE=1 (needs the PostgreSQL container)")


@pytest.fixture(scope="module")
def opened():
    return open_ontology()


def test_default_url_points_at_the_c360_database():
    assert DEFAULT_URL.endswith("/c360_ontology")


def test_domain_tables_are_concepts(opened):
    _, _, tools = opened
    concepts = set(tools.list_concepts())
    assert {"src_transactions", "dim_transactions", "dim_customers", "dim_account_tx_agg"} <= concepts


def test_dim_transactions_describes_its_event_column(opened):
    _, _, tools = opened
    described = tools.describe_concept("dim_transactions")
    assert "transacted_at" in str(described["columns"])


def test_raw_cdc_transactions_source_is_a_concept(opened):
    _, _, tools = opened
    assert tools.describe_concept("transactions")["found"] is not False


def test_no_kafka_connect_tables_in_the_ontology(opened):
    _, _, tools = opened
    assert not [c for c in tools.list_concepts() if c.startswith("my_connect")]


def test_raw_cdc_table_keeps_its_exact_column_types(opened):
    _, _, tools = opened
    columns = {c["name"]: c["flink_type"] for c in tools.describe_concept("cdc.public.transactions")["columns"]}
    assert columns["amount"] == "DECIMAL(18, 2)" and columns["transaction_id"] == "STRING"


def test_dim_transactions_has_typed_columns_and_lineage(opened):
    _, _, tools = opened
    described = tools.describe_concept("dim_transactions")
    columns = {c["name"]: c["flink_type"] for c in described["columns"]}
    assert columns["transacted_at"] == "TIMESTAMP_LTZ(6)"
    assert "src_transactions" in described["upstream"]


def test_concepts_are_domain_tables_not_schema_noise(opened):
    _, _, tools = opened
    assert not {"Envelope", "Value", "Source", "Record", "block"} & set(tools.list_concepts())


def test_every_table_has_event_time_and_watermark_on_confluent_cloud_defaults(opened):
    _, ontology, _ = opened
    tables = {e.id: e.name for e in ontology.entities if e.type == "EntityType"}
    missing = sorted(name for i, name in tables.items() if i not in ontology.flink_metadata)
    assert not missing, f"no flink metadata for {missing}"
    for entity_id, metadata in ontology.flink_metadata.items():
        assert (metadata.event_time_column, metadata.watermark_strategy) == ("$rowtime", "SOURCE_WATERMARK()"), tables[entity_id]


def test_dim_transactions_is_described_with_its_event_time(opened):
    _, _, tools = opened
    described = tools.describe_concept("dim_transactions")
    assert described["event_time_column"] == "$rowtime" and described["watermark_strategy"] == "SOURCE_WATERMARK()"


def test_changelog_modes_follow_the_config_of_each_dbt_model(opened):
    """Compare with a plain scan of the dbt SQL files: a `'changelog.mode': 'x'` entry of config()."""
    import re
    from pathlib import Path
    models = Path(__file__).resolve().parents[3].parent / "streamhouse_c360_demo" / "pipelines" / "models"
    declared = {}
    for sql in models.rglob("*.sql"):
        match = re.search(r"""['"]changelog\.mode['"]\s*:\s*['"](\w+)['"]""", sql.read_text())
        if match:
            declared[sql.stem] = match.group(1)
    assert "upsert" in declared.values(), "expected at least one upsert model in c360"
    _, ontology, _ = opened
    names = {e.id: e.name for e in ontology.entities if e.type == "EntityType"}
    stored = {names[i]: m.changelog_mode for i, m in ontology.flink_metadata.items()}
    assert {name: stored[name] for name in declared} == declared


def _c360_models():
    from pathlib import Path
    return Path(__file__).resolve().parents[3].parent / "streamhouse_c360_demo" / "pipelines" / "models"


def test_topic_of_every_dbt_model_is_its_file_name(opened):
    _, ontology, _ = opened
    by_id = {e.id: e for e in ontology.entities}
    for sql in _c360_models().rglob("*.sql"):
        meta = ontology.flink_metadata[f"dbt:{sql.stem}"]
        assert meta.topic_name == sql.stem, sql.stem
    assert ontology.flink_metadata["dbt:dim_customers"].topic_name == "dim_customers"
    raw = ontology.flink_metadata["dbt:source:cdc.transactions"]
    assert by_id[raw.entity_id].name == "transactions" and raw.topic_name == "cdc.public.transactions"


def test_primary_keys_are_the_ones_declared_in_the_dbt_yaml(opened):
    import re
    _, ontology, tools = opened
    names = {e.id: e.name for e in ontology.entities if e.type == "EntityType"}
    stored = {names[i]: m.primary_key for i, m in ontology.flink_metadata.items()}
    declared = {}
    for yml in _c360_models().rglob("*.yml"):
        text = yml.read_text()
        model = re.search(r"- name: (\w+)", text).group(1)
        columns = re.findall(r"- name: (\w+)\n(?:\s+(?:data_type|description):.*\n)*\s+constraints:\n(?:\s+- type: \w+\n(?:\s+expression:.*\n)?)*?\s+- type: primary_key", text)
        if columns:
            declared[model] = columns
    assert declared["src_transactions"] == ["transaction_id"]
    assert {m: stored[m] for m in declared} == declared
    assert tools.describe_concept("src_transactions")["temporal_join_safe"] is True


def test_registry_only_tables_get_the_topic_from_their_subject(opened):
    _, ontology, _ = opened
    names = {e.id: e.name for e in ontology.entities if e.type == "EntityType"}
    topics = {names[i]: m.topic_name for i, m in ontology.flink_metadata.items()}
    assert topics["country_codes_value"] == "country_codes"
    assert topics["currency_codes_value"] == "currency_codes"


def test_every_table_has_a_topic(opened):
    _, ontology, _ = opened
    names = {e.id: e.name for e in ontology.entities if e.type == "EntityType"}
    assert [names[i] for i, m in ontology.flink_metadata.items() if not m.topic_name] == []
    assert set(ontology.flink_metadata) == set(names)


def test_raw_tables_carry_their_cluster_name(opened):
    _, ontology, _ = opened
    names = {e.id: e.name for e in ontology.entities if e.type == "EntityType"}
    declared = {names[i]: m.table_name for i, m in ontology.flink_metadata.items() if m.table_name}
    assert declared["transactions"] == "cdc.public.transactions" and declared["customers"] == "cdc.public.customers"
    assert declared["country_codes_value"] == "country_codes"  # registry-only: named like its topic


def test_cluster_tables_are_what_the_ddl_arm_and_sql_must_use(opened):
    from query_assistant.ontology_db import cluster_tables
    _, ontology, _ = opened
    tables = cluster_tables(ontology)
    assert "cdc.public.transactions" in tables and "transactions" not in tables and "dim_transactions" in tables


def test_business_terms_resolve_to_the_most_curated_table(opened):
    _, _, tools = opened
    resolved = {term: tools.describe_concept(term)["table_name"] for term in ("transactions", "customers", "accounts", "cards")}
    assert resolved == {"transactions": "dim_transactions", "customers": "dim_customers",
                        "accounts": "src_accounts", "cards": "src_cards"}
    assert tools.describe_concept("transactions")["resolved_from"] == "transactions"


def test_the_raw_table_is_still_described_by_its_cluster_name_with_a_pointer_to_gold(opened):
    _, _, tools = opened
    raw = tools.describe_concept("cdc.public.transactions")
    assert raw["layer"] == "bronze" and raw["preferred"]["table_name"] == "dim_transactions"


def test_the_validator_accepts_cluster_names_and_pushes_towards_gold(opened):
    _, _, tools = opened
    raw = tools.validate_flink_sql("SELECT COUNT(*) FROM `cdc.public.transactions`")["warnings"]
    assert not any("not in the ontology" in w for w in raw) and any("dim_transactions" in w for w in raw)
    wrong = tools.validate_flink_sql("SELECT COUNT(*) FROM transactions")["warnings"]
    assert any("not a table name on the cluster" in w for w in wrong)
    assert tools.validate_flink_sql("SELECT COUNT(*) FROM dim_transactions")["warnings"] == []
