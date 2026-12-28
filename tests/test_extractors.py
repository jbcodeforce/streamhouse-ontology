import logging

import pytest

from streamhouse_ontology.extractors.dbt_extractor import DbtExtractor

SCHEMA_YML = """
version: 2
models:
  - name: customers
    description: Customer dimension
    columns:
      - name: customer_id
        description: Primary key
      - name: email
        description: Customer email
"""


def _dbt_project(tmp_path, files: dict[str, str], project_yml="name: test_project\nversion: 1.0.0"):
    """Write a minimal dbt project; `files` maps paths under models/ to content."""
    root = tmp_path / "dbt_project"
    (root / "models").mkdir(parents=True)
    (root / "dbt_project.yml").write_text(project_yml)
    for rel, content in files.items():
        f = root / "models" / rel
        f.parent.mkdir(parents=True, exist_ok=True)
        f.write_text(content)
    return str(root)


def _by_name(entities, name):
    return [e for e in entities if e.name == name]


def test_dbt_extractor_parses_models(tmp_path):
    entities, relationships = DbtExtractor(_dbt_project(tmp_path, {"schema.yml": SCHEMA_YML})).extract()

    customers = _by_name(entities, "customers")[0]
    assert customers.type == "EntityType"
    assert customers.source == "dbt"
    assert customers.description == "Customer dimension"

    customer_id = _by_name(entities, "customer_id")[0]
    assert customer_id.type == "ValueType"
    assert customer_id.description == "Primary key"
    assert any(
        r.type == "has_field"
        and r.source_entity_id == customers.id
        and r.target_entity_id == customer_id.id
        for r in relationships
    )


def test_same_column_name_in_two_models_gets_distinct_entities(tmp_path):
    yml = """
version: 2
models:
  - name: orders
    columns: [{name: customer_id, description: FK}]
  - name: customers
    columns: [{name: customer_id, description: PK}]
"""
    entities, _ = DbtExtractor(_dbt_project(tmp_path, {"schema.yml": yml})).extract()

    ids = [e.id for e in _by_name(entities, "customer_id")]
    assert len(ids) == 2 and len(set(ids)) == 2
    assert len({e.id for e in entities}) == len(entities)


def test_missing_descriptions_keep_the_entity_and_warn(tmp_path, caplog):
    yml = """
version: 2
models:
  - name: orders
    columns:
      - name: order_id
"""
    with caplog.at_level(logging.WARNING):
        entities, relationships = DbtExtractor(_dbt_project(tmp_path, {"schema.yml": yml})).extract()

    assert _by_name(entities, "orders")[0].description == ""
    assert _by_name(entities, "order_id")[0].description == ""
    assert len(relationships) == 1
    assert "orders" in caplog.text and "order_id" in caplog.text


def test_malformed_yaml_file_is_skipped_with_warning(tmp_path, caplog):
    files = {"bad.yml": "models: [unclosed", "schema.yml": SCHEMA_YML}
    with caplog.at_level(logging.WARNING):
        entities, _ = DbtExtractor(_dbt_project(tmp_path, files)).extract()

    assert _by_name(entities, "customers")
    assert "bad.yml" in caplog.text


UNQUOTED_COLON_YML = """version: 2
models:
  - name: dim_transactions
    description: Gold transactions.
    columns:
      - name: order_size_category
        data_type: string
        description: Order-size bucket used by fraud and SMB-spike CEP patterns:
          Small (< $200), Medium (< $500),
          Large (>= $1500).
      - name: generation_segment
        description: Generational cohort derived from age at last event: Gen Z,
          Millennial, Gen X, or Boomer+.
      - name: generation
        description: Generational cohort: Gen Z, Millennial, Gen X, or Boomer+.
      - name: plain
        description: Fine as it is.
"""


def test_unquoted_colons_in_descriptions_are_read_not_skipped(tmp_path, caplog):
    """dbt projects in the wild hold `description: a: b` plain scalars, single or multi line, that strict YAML rejects."""
    with caplog.at_level(logging.WARNING):
        entities, _ = DbtExtractor(_dbt_project(tmp_path, {"schema.yml": UNQUOTED_COLON_YML})).extract()

    assert _by_name(entities, "dim_transactions")
    assert _by_name(entities, "order_size_category")[0].description == (
        "Order-size bucket used by fraud and SMB-spike CEP patterns: Small (< $200), Medium (< $500), Large (>= $1500).")
    assert _by_name(entities, "generation_segment")[0].description == (
        "Generational cohort derived from age at last event: Gen Z, Millennial, Gen X, or Boomer+.")
    assert _by_name(entities, "generation")[0].description == "Generational cohort: Gen Z, Millennial, Gen X, or Boomer+."
    assert _by_name(entities, "plain")[0].description == "Fine as it is."
    assert "invalid YAML" not in caplog.text


def test_unquoted_colon_repair_leaves_valid_block_scalars_alone(tmp_path):
    yml = ("models:\n  - name: m\n    description: >\n      folded: text\n      goes on\n"
           "    columns:\n      - name: c\n        description: \"quoted: ok\"\n")
    entities, _ = DbtExtractor(_dbt_project(tmp_path, {"schema.yml": yml})).extract()
    assert _by_name(entities, "m")[0].description == "folded: text goes on"
    assert _by_name(entities, "c")[0].description == "quoted: ok"


def test_yaml_still_broken_after_repair_is_skipped_once_per_file(tmp_path, caplog):
    files = {"bad.yml": "models: [unclosed\n  description: a: b\n", "schema.yml": SCHEMA_YML}
    extractor = DbtExtractor(_dbt_project(tmp_path, files))
    with caplog.at_level(logging.WARNING):
        extractor.extract()
        extractor.extract_metadata()
    assert caplog.text.count("bad.yml") == 1


@pytest.mark.parametrize(
    "content",
    ["", "version: 2\n", "version: 2\nmodels:\n", "- just\n- a list\n", "models: {not: a list}\n"],
)
def test_files_without_usable_models_yield_nothing(tmp_path, content):
    entities, relationships = DbtExtractor(_dbt_project(tmp_path, {"schema.yml": content})).extract()
    assert entities == [] and relationships == []


def test_malformed_model_entries_are_skipped_not_fatal(tmp_path, caplog):
    yml = """
version: 2
models:
  - description: no name here
  - just a string
  - name: orders
    columns:
      - {description: column without a name}
      - name: order_id
        description: ok
"""
    with caplog.at_level(logging.WARNING):
        entities, relationships = DbtExtractor(_dbt_project(tmp_path, {"schema.yml": yml})).extract()

    assert sorted(e.name for e in entities) == ["order_id", "orders"]
    assert len(relationships) == 1


def test_walks_nested_directories_and_both_yaml_extensions(tmp_path):
    files = {
        "staging/a.yml": "version: 2\nmodels:\n  - name: a\n",
        "marts/core/b.yaml": "version: 2\nmodels:\n  - name: b\n",
        "marts/core/readme.md": "not yaml",
    }
    entities, _ = DbtExtractor(_dbt_project(tmp_path, files)).extract()
    assert sorted(e.name for e in entities) == ["a", "b"]


def test_honours_model_paths_from_dbt_project_yml(tmp_path):
    root = tmp_path / "p"
    (root / "pipelines").mkdir(parents=True)
    (root / "dbt_project.yml").write_text("name: p\nmodel-paths: ['pipelines']\n")
    (root / "pipelines" / "s.yml").write_text("version: 2\nmodels:\n  - name: orders\n")
    entities, _ = DbtExtractor(str(root)).extract()
    assert [e.name for e in entities] == ["orders"]


def test_missing_dbt_project_yml_raises(tmp_path):
    with pytest.raises(FileNotFoundError):
        DbtExtractor(str(tmp_path)).extract()


def test_extraction_is_deterministic(tmp_path):
    path = _dbt_project(tmp_path, {"schema.yml": SCHEMA_YML})
    assert DbtExtractor(path).extract() == DbtExtractor(path).extract()


SOURCES_YML = """
version: 2
sources:
  - name: cc
    tables:
      - name: orders_cdc
        description: Orders CDC
        columns:
          - name: order_id
            description: Order key
      - name: customers_cdc
"""


def _rels(relationships, type_):
    return [r for r in relationships if r.type == type_]


def _entity(entities, entity_id):
    return next(e for e in entities if e.id == entity_id)


def test_sources_become_entities_with_columns(tmp_path, caplog):
    with caplog.at_level(logging.WARNING):
        entities, relationships = DbtExtractor(_dbt_project(tmp_path, {"sources.yml": SOURCES_YML})).extract()

    orders = _entity(entities, "dbt:source:cc.orders_cdc")
    assert (orders.name, orders.type, orders.description) == ("orders_cdc", "EntityType", "Orders CDC")
    col = _entity(entities, "dbt:source:cc.orders_cdc.order_id")
    assert col.type == "ValueType"
    assert [r.target_entity_id for r in _rels(relationships, "has_field")] == [col.id]
    assert _entity(entities, "dbt:source:cc.customers_cdc").description == ""
    assert "customers_cdc" in caplog.text


def test_source_and_model_with_same_name_do_not_collide(tmp_path):
    yml = SOURCES_YML + "\nmodels:\n  - name: orders_cdc\n"
    entities, _ = DbtExtractor(_dbt_project(tmp_path, {"s.yml": yml})).extract()
    assert len({e.id for e in entities}) == len(entities)
    assert len(_by_name(entities, "orders_cdc")) == 2


MODEL_SQL = """
{{ config(materialized='table') }}
select o.order_id, c.email
from {{ ref('orders') }} o
left join {{ ref('customers') }} c on o.customer_id = c.customer_id
"""
MODELS_YML = "version: 2\nmodels:\n  - name: orders\n  - name: customers\n  - name: order_summary\n"


def test_ref_and_join_in_model_sql_become_relationships(tmp_path):
    files = {"s.yml": MODELS_YML, "order_summary.sql": MODEL_SQL}
    entities, relationships = DbtExtractor(_dbt_project(tmp_path, files)).extract()

    refs = {(r.source_entity_id, r.target_entity_id) for r in _rels(relationships, "references")}
    assert refs == {("dbt:order_summary", "dbt:orders"), ("dbt:order_summary", "dbt:customers")}

    (join,) = _rels(relationships, "joins_to")
    assert (join.source_entity_id, join.target_entity_id) == ("dbt:orders", "dbt:customers")
    assert join.metadata == {"model": "order_summary", "join_type": "left",
                             "keys": [["customer_id", "customer_id"]]}


def test_source_calls_resolve_to_source_entities(tmp_path):
    files = {
        "src.yml": SOURCES_YML,
        "m.sql": "select * from {{ source('cc', 'orders_cdc') }}",
    }
    entities, relationships = DbtExtractor(_dbt_project(tmp_path, files)).extract()
    (ref,) = _rels(relationships, "references")
    assert (ref.source_entity_id, ref.target_entity_id) == ("dbt:m", "dbt:source:cc.orders_cdc")


def test_sql_only_model_gets_an_entity_with_a_warning(tmp_path, caplog):
    files = {"s.yml": MODELS_YML, "extra.sql": "select * from {{ ref('orders') }}"}
    with caplog.at_level(logging.WARNING):
        entities, relationships = DbtExtractor(_dbt_project(tmp_path, files)).extract()
    assert _entity(entities, "dbt:extra").description == ""
    assert "extra" in caplog.text
    assert ("dbt:extra", "dbt:orders") in {(r.source_entity_id, r.target_entity_id) for r in relationships}


def test_jinja_control_blocks_and_expressions_are_tolerated(tmp_path):
    sql = """
{% set routes = get_routes() %}
select '{{ var("x") }}' as x, a.k
from {{ ref('orders') }} a
{% if true %} where a.k > 0 {% endif %}
"""
    files = {"s.yml": MODELS_YML, "m.sql": sql}
    _, relationships = DbtExtractor(_dbt_project(tmp_path, files)).extract()
    assert ("dbt:m", "dbt:orders") in {(r.source_entity_id, r.target_entity_id) for r in relationships}


def test_unparseable_sql_warns_and_keeps_the_model(tmp_path, caplog):
    files = {"s.yml": "version: 2\nmodels:\n  - name: m\n", "m.sql": "select from where ((("}
    with caplog.at_level(logging.WARNING):
        entities, relationships = DbtExtractor(_dbt_project(tmp_path, files)).extract()
    assert _entity(entities, "dbt:m")
    assert _rels(relationships, "references") == []
    assert "m.sql" in caplog.text


def test_unresolvable_references_are_skipped_with_warning(tmp_path, caplog):
    files = {"m.sql": "select * from {{ ref('ghost') }} join {{ source('x','y') }} on 1=1"}
    with caplog.at_level(logging.WARNING):
        entities, relationships = DbtExtractor(_dbt_project(tmp_path, files)).extract()
    assert _rels(relationships, "references") == []
    assert "ghost" in caplog.text and "x.y" in caplog.text


def test_bare_table_names_resolve_to_known_entities_by_name_case_insensitively(tmp_path):
    files = {"s.yml": MODELS_YML, "m.sql": "select * from Orders o join customers c on o.k = c.k"}
    _, relationships = DbtExtractor(_dbt_project(tmp_path, files)).extract()
    (join,) = _rels(relationships, "joins_to")
    assert (join.source_entity_id, join.target_entity_id) == ("dbt:orders", "dbt:customers")


def test_cte_joins_are_looked_through_for_lineage(tmp_path):
    sql = "with l as (select * from {{ ref('orders') }}) select * from l"
    files = {"s.yml": MODELS_YML, "m.sql": sql}
    _, relationships = DbtExtractor(_dbt_project(tmp_path, files)).extract()
    assert [(r.source_entity_id, r.target_entity_id) for r in _rels(relationships, "references")] == [
        ("dbt:m", "dbt:orders")
    ]


def test_relationship_ids_are_unique(tmp_path):
    files = {"s.yml": MODELS_YML + "".join(f"  - name: m{i}\n" for i in range(2)),
             "m0.sql": MODEL_SQL, "m1.sql": MODEL_SQL}
    _, relationships = DbtExtractor(_dbt_project(tmp_path, files)).extract()
    assert len({r.id for r in relationships}) == len(relationships)


def test_same_join_twice_in_one_model_yields_one_relationship(tmp_path):
    sql = ("select 1 from {{ ref('orders') }} a join {{ ref('customers') }} c on a.k = c.k "
           "join {{ ref('customers') }} c2 on a.j = c2.j")
    files = {"s.yml": MODELS_YML, "m.sql": sql}
    _, relationships = DbtExtractor(_dbt_project(tmp_path, files)).extract()
    assert len({r.id for r in relationships}) == len(relationships)
    assert len(_rels(relationships, "joins_to")) == 1


def test_config_block_containing_jinja_is_removed_whole():
    # real case (streamhouse_c360_demo): a pre_hook string inside config() holds its own {{ source() }}
    from streamhouse_ontology.extractors.dbt_extractor import _render_jinja
    sql = """{{ config(
    materialized = 'streaming_table',
    pre_hook=["ALTER TABLE {{ source('cdc', 'transactions') }} SET ( 'changelog.mode' = 'append')"]
) }}
SELECT transaction_id FROM {{ source('cdc', 'transactions') }}
"""
    rendered = _render_jinja(sql)
    assert "SET (" not in rendered and "pre_hook" not in rendered
    assert rendered.strip() == 'SELECT transaction_id FROM "source:cdc.transactions"'


# --- Flink metadata declared in dbt: changelog mode in config(), watermark in the model's YAML ---------------

def _metadata(tmp_path, files):
    return DbtExtractor(_dbt_project(tmp_path, files)).extract_metadata()


def test_changelog_mode_is_read_from_the_with_option_of_config(tmp_path):
    sql = "{{ config(materialized='streaming_table', with={'changelog.mode': 'upsert', 'value.format': 'avro-registry'}) }}\nselect 1"
    metadata = _metadata(tmp_path, {"s.yml": "models:\n  - name: m\n", "m.sql": sql})
    assert metadata["dbt:m"].changelog_mode == "upsert"
    assert metadata["dbt:m"].event_time_column is None


def test_changelog_mode_survives_a_pre_hook_with_its_own_jinja_and_double_quotes(tmp_path):
    sql = '''{{ config(
    materialized = 'streaming_table',
    with= {"changelog.mode": "retract", 'connector': 'confluent'},
    pre_hook=["ALTER TABLE {{ source('cdc', 'cards') }} SET ( 'changelog.mode' = 'append')"]
) }}
select 1'''
    assert _metadata(tmp_path, {"m.sql": sql})["dbt:m"].changelog_mode == "retract"


def test_a_model_that_declares_nothing_still_has_its_topic_and_the_defaults(tmp_path):
    metadata = _metadata(tmp_path, {"s.yml": "models:\n  - name: m\n", "m.sql": "{{ config(materialized='table') }}\nselect 1"})
    meta = metadata["dbt:m"]
    assert (meta.topic_name, meta.primary_key, meta.changelog_mode) == ("m", [], "append")
    assert (meta.event_time_column, meta.watermark_strategy) == (None, None)


def test_watermark_is_read_from_a_custom_constraint_in_the_model_yaml(tmp_path):
    yml = """
models:
  - name: rides
    constraints:
      - type: custom
        expression: "WATERMARK FOR pickup_ts AS pickup_ts - INTERVAL '5' SECOND"
"""
    (meta,) = _metadata(tmp_path, {"s.yml": yml, "rides.sql": "select 1"}).values()
    assert meta.entity_id == "dbt:rides"
    assert meta.event_time_column == "pickup_ts"
    assert meta.watermark_strategy == "pickup_ts - INTERVAL '5' SECOND"


def test_watermark_column_quoting_is_removed(tmp_path):
    yml = "models:\n  - name: m\n    constraints:\n      - type: custom\n        expression: \"WATERMARK FOR `ts` AS `ts` - INTERVAL '1' SECOND\"\n"
    assert _metadata(tmp_path, {"s.yml": yml})["dbt:m"].event_time_column == "ts"


def test_other_constraints_are_not_mistaken_for_a_watermark(tmp_path):
    yml = "models:\n  - name: m\n    constraints:\n      - type: custom\n        expression: \"CHECK (a > 0)\"\n"
    meta = _metadata(tmp_path, {"s.yml": yml, "m.sql": "select 1"})["dbt:m"]
    assert (meta.event_time_column, meta.watermark_strategy) == (None, None)


def test_watermark_and_changelog_mode_of_one_model_come_together(tmp_path):
    yml = "models:\n  - name: m\n    constraints:\n      - type: custom\n        expression: \"WATERMARK FOR ts AS ts - INTERVAL '2' SECOND\"\n"
    sql = "{{ config(with={'changelog.mode': 'upsert'}) }}\nselect 1"
    meta = _metadata(tmp_path, {"s.yml": yml, "m.sql": sql})["dbt:m"]
    assert (meta.changelog_mode, meta.event_time_column) == ("upsert", "ts")


# --- topic and primary key declared in dbt ------------------------------------------------------------------

def test_the_topic_of_a_model_is_its_name_even_without_a_sql_file(tmp_path):
    metadata = _metadata(tmp_path, {"s.yml": "models:\n  - name: with_sql\n  - name: yaml_only\n", "with_sql.sql": "select 1"})
    assert metadata["dbt:with_sql"].topic_name == "with_sql"
    assert metadata["dbt:yaml_only"].topic_name == "yaml_only"


def test_the_topic_of_a_sql_only_model_is_the_file_name(tmp_path):
    assert _metadata(tmp_path, {"orders_clean.sql": "select 1"})["dbt:orders_clean"].topic_name == "orders_clean"


def test_the_topic_of_a_source_table_is_its_identifier_or_else_its_name(tmp_path):
    yml = """
sources:
  - name: cdc
    tables:
      - name: transactions
        identifier: cdc.public.transactions
      - name: plain
"""
    metadata = _metadata(tmp_path, {"sources.yml": yml})
    assert metadata["dbt:source:cdc.transactions"].topic_name == "cdc.public.transactions"
    assert metadata["dbt:source:cdc.plain"].topic_name == "plain"


def test_the_cluster_table_name_of_a_source_is_its_identifier_and_a_model_has_none(tmp_path):
    yml = "sources:\n  - name: cdc\n    tables:\n      - name: transactions\n        identifier: cdc.public.transactions\n      - name: plain\nmodels:\n  - name: m\n"
    metadata = _metadata(tmp_path, {"s.yml": yml, "m.sql": "select 1"})
    assert metadata["dbt:source:cdc.transactions"].table_name == "cdc.public.transactions"
    assert metadata["dbt:source:cdc.plain"].table_name is None  # same as its entity name
    assert metadata["dbt:m"].table_name is None


def test_primary_key_is_read_from_column_constraints(tmp_path):
    yml = """
models:
  - name: m
    columns:
      - name: id
        constraints:
          - type: not_null
          - type: primary_key
            expression: "not enforced"
      - name: other
        constraints:
          - type: not_null
"""
    assert _metadata(tmp_path, {"s.yml": yml})["dbt:m"].primary_key == ["id"]


def test_composite_primary_key_from_several_columns_keeps_column_order(tmp_path):
    yml = """
models:
  - name: m
    columns:
      - name: account_id
        constraints: [{type: primary_key}]
      - name: note
      - name: day
        constraints: [{type: primary_key}]
"""
    assert _metadata(tmp_path, {"s.yml": yml})["dbt:m"].primary_key == ["account_id", "day"]


def test_primary_key_from_a_model_level_constraint(tmp_path):
    yml = "models:\n  - name: m\n    constraints:\n      - type: primary_key\n        columns: [a, b]\n"
    assert _metadata(tmp_path, {"s.yml": yml})["dbt:m"].primary_key == ["a", "b"]


def test_not_null_alone_is_not_a_primary_key(tmp_path):
    yml = "models:\n  - name: m\n    columns:\n      - name: a\n        constraints: [{type: not_null}]\n"
    assert _metadata(tmp_path, {"s.yml": yml})["dbt:m"].primary_key == []


def test_dbt_entities_carry_an_iri(tmp_path):
    yml = """
models:
  - name: orders
    columns:
      - name: order_id
sources:
  - name: raw
    schema: landing
    tables:
      - name: customers
        columns:
          - name: cid
"""
    entities, _ = DbtExtractor(_dbt_project(tmp_path, {"schema.yml": yml})).extract()
    iris = {e.id: e.iri for e in entities}
    assert iris["dbt:orders"] == "dbt:test_project/orders"
    assert iris["dbt:orders.order_id"] == "dbt:test_project/orders.order_id"
    assert iris["dbt:source:raw.customers"] == "dbt:test_project/landing.customers"
    assert iris["dbt:source:raw.customers.cid"] == "dbt:test_project/landing.customers.cid"


def test_dbt_model_without_yaml_entry_carries_an_iri(tmp_path):
    entities, _ = DbtExtractor(_dbt_project(tmp_path, {"m.sql": "select 1 as a"})).extract()
    assert next(e for e in entities if e.id == "dbt:m").iri == "dbt:test_project/m"


TYPED_YML = """
models:
- name: dim_tx
  description: d
  columns:
  - name: transaction_id
    data_type: varchar(2147483647)
    description: key
    constraints:
      - type: not_null
      - type: primary_key
  - name: amount
    data_type: DECIMAL(18,2)
    description: amount
  - name: note
    description: no declared type
"""


def test_column_data_type_and_nullability_become_has_field_metadata(tmp_path):
    _, relationships = DbtExtractor(_dbt_project(tmp_path, {"schema.yml": TYPED_YML})).extract()
    meta = {r.target_entity_id.rsplit(".", 1)[1]: r.metadata for r in relationships if r.type == "has_field"}
    assert meta["transaction_id"] == {"data_type": "varchar(2147483647)", "flink_type": "varchar(2147483647)", "nullable": False}
    assert meta["amount"] == {"data_type": "DECIMAL(18,2)", "flink_type": "DECIMAL(18,2)", "nullable": True}
    assert meta["note"] == {}
