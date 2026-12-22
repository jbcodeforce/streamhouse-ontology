import psycopg
import pytest

from streamhouse_ontology.storage import db

EXPECTED_TABLES = {
    "ontology_entities",
    "ontology_relationships",
    "ontology_embeddings",
    "flink_metadata",
    "enrichment_metadata",
}


def _tables(conn):
    rows = db._fetch_all(
        conn, "SELECT table_name FROM information_schema.tables WHERE table_schema = 'public'"
    )
    return {r[0] for r in rows}


def test_migrate_creates_all_tables(db_conn):
    assert EXPECTED_TABLES <= _tables(db_conn)


def test_migrate_is_idempotent(db_conn):
    db.migrate(db_conn)
    assert EXPECTED_TABLES <= _tables(db_conn)


def test_embedding_column_is_384_dimensional(db_conn, sample_ontology):
    e = sample_ontology["entities"][0]
    db._execute(
        db_conn,
        "INSERT INTO ontology_entities (id, name, type, description, source) VALUES (%s,%s,%s,%s,%s)",
        (e["id"], e["name"], e["type"], e["description"], e["source"]),
    )
    ok = "[" + ",".join(["0.1"] * 384) + "]"
    db._execute(
        db_conn,
        "INSERT INTO ontology_embeddings (entity_id, embedding, description_text) VALUES (%s,%s::vector,%s)",
        (e["id"], ok, "orders"),
    )
    with pytest.raises(psycopg.errors.DataException):
        db._execute(
            db_conn,
            "UPDATE ontology_embeddings SET embedding = %s::vector",
            ("[" + ",".join(["0.1"] * 3) + "]",),
        )


def test_entity_type_is_constrained(db_conn):
    with pytest.raises(psycopg.errors.CheckViolation):
        db._execute(
            db_conn,
            "INSERT INTO ontology_entities (id, name, type, source) VALUES ('x','x','Bogus','dbt')",
        )


def test_changelog_mode_is_constrained(db_conn, sample_ontology):
    e = sample_ontology["entities"][0]
    db._execute(
        db_conn,
        "INSERT INTO ontology_entities (id, name, type, source) VALUES (%s,%s,%s,%s)",
        (e["id"], e["name"], e["type"], e["source"]),
    )
    with pytest.raises(psycopg.errors.CheckViolation):
        db._execute(
            db_conn,
            "INSERT INTO flink_metadata (entity_id, primary_key, changelog_mode) VALUES (%s,%s,'bogus')",
            (e["id"], ["order_id"]),
        )


def test_enrichment_targets_exactly_one_of_entity_or_relationship(db_conn):
    with pytest.raises(psycopg.errors.CheckViolation):
        db._execute(
            db_conn,
            "INSERT INTO enrichment_metadata (suggestion_type, suggestion) VALUES ('join', '{}')",
        )


def test_flink_metadata_defaults_to_append_and_requires_entity(db_conn):
    with pytest.raises(psycopg.errors.ForeignKeyViolation):
        db._execute(
            db_conn,
            "INSERT INTO flink_metadata (entity_id, primary_key) VALUES ('missing', '{}')",
        )


def test_fetch_helpers_roundtrip(db_conn):
    db._execute(
        db_conn,
        "INSERT INTO ontology_entities (id, name, type, source) VALUES ('1','a','EntityType','dbt')",
    )
    assert db._fetch_one(db_conn, "SELECT name FROM ontology_entities WHERE id = %s", ("1",)) == ("a",)
    assert db._fetch_one(db_conn, "SELECT name FROM ontology_entities WHERE id = %s", ("zz",)) is None
    assert db._fetch_all(db_conn, "SELECT name FROM ontology_entities") == [("a",)]


@pytest.mark.parametrize("mode", ["append", "upsert", "retract"])
def test_changelog_mode_accepts_flink_modes(db_conn, mode):
    db._execute(
        db_conn, "INSERT INTO ontology_entities (id, name, type, source) VALUES ('1','a','EntityType','dbt')"
    )
    db._execute(
        db_conn, "INSERT INTO flink_metadata (entity_id, primary_key, changelog_mode) VALUES ('1','{}',%s)", (mode,)
    )


@pytest.mark.parametrize("source,ok", [("dbt", True), ("schema_registry", True), ("flink", True), ("other", False)])
def test_entity_source_is_constrained(db_conn, source, ok):
    insert = lambda: db._execute(
        db_conn, "INSERT INTO ontology_entities (id, name, type, source) VALUES ('1','a','EntityType',%s)", (source,)
    )
    if ok:
        insert()
    else:
        with pytest.raises(psycopg.errors.CheckViolation):
            insert()


# --- StorageLayer -------------------------------------------------------------------------

from streamhouse_ontology.ontology.models import Entity, FlinkMetadata, Ontology, Relationship  # noqa: E402
from streamhouse_ontology.storage.queries import StorageLayer  # noqa: E402


def small_ontology():
    entities = [
        Entity(id="1", name="orders", type="EntityType", description="Orders", source="dbt"),
        Entity(id="2", name="order_id", type="ValueType", description="Order ID", source="dbt"),
    ]
    relationships = [Relationship(id="r1", source_entity_id="1", target_entity_id="2", type="has_field")]
    flink_meta = {"1": FlinkMetadata(entity_id="1", primary_key=["order_id"], topic_name="orders")}
    return Ontology(entities=entities, relationships=relationships, flink_metadata=flink_meta)


def normalized(o: Ontology):
    """Order-insensitive view of an ontology for equality checks."""
    return (sorted(o.entities, key=lambda e: e.id), sorted(o.relationships, key=lambda r: r.id),
            dict(sorted(o.flink_metadata.items())))


def count(conn, table):
    return db._fetch_one(conn, f"SELECT count(*) FROM {table}")[0]


def test_migrate_adds_the_iri_column_to_an_older_entities_table(db_conn):
    db._execute(db_conn, "ALTER TABLE ontology_entities DROP COLUMN iri")
    db.migrate(db_conn)
    assert db._fetch_one(db_conn, "SELECT iri FROM ontology_entities") is None


def test_persist_and_query_ontology(db_conn):
    store = StorageLayer(db_conn)
    store.persist_ontology(small_ontology())

    entity = store.query_entity("orders")
    assert entity.name == "orders"
    rels = store.query_relationships("1")
    assert len(rels) == 1
    assert (rels[0].source_entity_id, rels[0].target_entity_id, rels[0].type) == ("1", "2", "has_field")


def test_load_ontology_round_trips_what_was_persisted(db_conn):
    store = StorageLayer(db_conn)
    store.persist_ontology(small_ontology())
    assert normalized(store.load_ontology()) == normalized(small_ontology())


def test_round_trip_of_an_ontology_built_by_the_real_extractors(db_conn, built_ontology):
    store = StorageLayer(db_conn)
    store.persist_ontology(built_ontology)
    assert normalized(store.load_ontology()) == normalized(built_ontology)


def test_iri_and_nested_metadata_survive_the_round_trip(db_conn):
    o = Ontology(
        entities=[Entity("a", "a", "EntityType", "", "dbt", iri="http://x/a"), Entity("b", "b", "EntityType", "", "flink")],
        relationships=[Relationship("j", "a", "b", "joins_to",
                                    {"keys": [["x", "y"]], "temporal": False, "logical_type": None, "n": 3})],
        flink_metadata={"a": FlinkMetadata("a", ["x", "y"], "ts", "ts - INTERVAL '5' SECOND", "retract", "t")},
    )
    store = StorageLayer(db_conn)
    store.persist_ontology(o)
    assert normalized(store.load_ontology()) == normalized(o)


def test_persisting_twice_is_idempotent_and_updates_changed_fields(db_conn):
    store = StorageLayer(db_conn)
    store.persist_ontology(small_ontology())
    changed = small_ontology()
    changed.entities[0].description = "Orders, revised"
    changed.relationships[0].metadata = {"data_type": "INT"}
    changed.flink_metadata["1"].changelog_mode = "upsert"
    store.persist_ontology(changed)

    assert (count(db_conn, "ontology_entities"), count(db_conn, "ontology_relationships"),
            count(db_conn, "flink_metadata")) == (2, 1, 1)
    assert normalized(store.load_ontology()) == normalized(changed)


def test_persist_is_atomic_and_a_bad_ontology_leaves_the_database_unchanged(db_conn):
    store = StorageLayer(db_conn)
    store.persist_ontology(small_ontology())
    bad = small_ontology()
    bad.entities.append(Entity("3", "extra", "EntityType", "", "dbt"))
    bad.relationships.append(Relationship("r2", "1", "missing", "references"))

    with pytest.raises(psycopg.errors.ForeignKeyViolation):
        store.persist_ontology(bad)
    assert normalized(store.load_ontology()) == normalized(small_ontology())


def test_empty_ontology_can_be_persisted_and_loaded(db_conn):
    store = StorageLayer(db_conn)
    store.persist_ontology(Ontology([], [], {}))
    assert normalized(store.load_ontology()) == ([], [], {})


def test_replace_ontology_removes_what_disappeared_and_keeps_enrichment_of_survivors(db_conn):
    store = StorageLayer(db_conn)
    old = small_ontology()
    old.entities.append(Entity("3", "gone", "EntityType", "", "dbt"))
    old.relationships.append(Relationship("r2", "1", "3", "references"))
    old.flink_metadata["3"] = FlinkMetadata("3", [])
    store.persist_ontology(old)
    for entity_id in ("1", "3"):
        db._execute(db_conn, "INSERT INTO enrichment_metadata (entity_id, suggestion_type, suggestion, human_approved) "
                             "VALUES (%s, 'synonym', '{}', true)", (entity_id,))

    store.replace_ontology(small_ontology())

    assert normalized(store.load_ontology()) == normalized(small_ontology())
    assert db._fetch_all(db_conn, "SELECT entity_id FROM enrichment_metadata") == [("1",)]


def test_replace_with_a_failing_ontology_changes_nothing(db_conn):
    store = StorageLayer(db_conn)
    store.persist_ontology(small_ontology())
    bad = Ontology([Entity("9", "x", "EntityType", "", "dbt")], [Relationship("r", "9", "nope", "references")], {})
    with pytest.raises(psycopg.errors.ForeignKeyViolation):
        store.replace_ontology(bad)
    assert normalized(store.load_ontology()) == normalized(small_ontology())


def test_delete_ontology_empties_every_table(db_conn):
    store = StorageLayer(db_conn)
    store.persist_ontology(small_ontology())
    db._execute(db_conn, "INSERT INTO enrichment_metadata (entity_id, suggestion_type, suggestion) VALUES ('1','join','{}')")
    db._execute(db_conn, "INSERT INTO ontology_embeddings (entity_id, embedding) VALUES ('1', %s::vector)",
                ("[" + ",".join(["0"] * 384) + "]",))
    store.delete_ontology()
    for table in EXPECTED_TABLES:
        assert count(db_conn, table) == 0


def test_query_entity_is_case_insensitive_and_prefers_entity_types(db_conn):
    store = StorageLayer(db_conn)
    store.persist_ontology(Ontology(
        [Entity("a", "Order", "ValueType", "col", "dbt"), Entity("b", "order", "EntityType", "table", "dbt")], [], {}))
    assert store.query_entity("ORDER").id == "b"
    assert store.query_entity("nope") is None


def test_query_entities_returns_every_match(db_conn):
    store = StorageLayer(db_conn)
    store.persist_ontology(Ontology(
        [Entity("a", "id", "ValueType", "", "dbt"), Entity("b", "ID", "ValueType", "", "flink"),
         Entity("c", "other", "ValueType", "", "dbt")], [], {}))
    assert [e.id for e in store.query_entities("id")] == ["a", "b"]
    assert store.query_entities("zzz") == []


def test_query_all_entities_is_sorted_by_name_and_can_filter_by_type(db_conn):
    store = StorageLayer(db_conn)
    store.persist_ontology(Ontology(
        [Entity("1", "Zeta", "EntityType", "", "dbt"), Entity("2", "alpha", "EntityType", "", "dbt"),
         Entity("3", "col", "ValueType", "", "dbt")], [], {}))
    assert [e.name for e in store.query_all_entities()] == ["alpha", "col", "Zeta"]
    assert [e.name for e in store.query_all_entities("EntityType")] == ["alpha", "Zeta"]


def test_query_relationships_matches_source_or_target(db_conn):
    store = StorageLayer(db_conn)
    o = Ontology(
        [Entity(i, i, "EntityType", "", "dbt") for i in "abc"],
        [Relationship("r1", "a", "b", "joins_to"), Relationship("r2", "b", "c", "joins_to")], {})
    store.persist_ontology(o)
    assert [r.id for r in store.query_relationships("b")] == ["r1", "r2"]
    assert [r.id for r in store.query_relationships("a")] == ["r1"]
    assert store.query_relationships("zzz") == []


def test_query_flink_metadata(db_conn):
    store = StorageLayer(db_conn)
    store.persist_ontology(small_ontology())
    assert store.query_flink_metadata("1") == FlinkMetadata("1", ["order_id"], None, None, "append", "orders")
    assert store.query_flink_metadata("2") is None


def test_relationships_come_back_in_insertion_order_not_id_order(db_conn):
    store = StorageLayer(db_conn)
    entities = [Entity(i, i, "EntityType", "", "dbt") for i in ("t", "c1", "c2", "c3")]
    rels = [Relationship(f"{i}", "t", c, "has_field") for i, c in (("z", "c1"), ("a", "c2"), ("m", "c3"))]
    store.persist_ontology(Ontology(entities, rels, {}))

    assert [r.id for r in store.query_all_relationships()] == ["z", "a", "m"]
    assert [r.id for r in store.query_relationships("t")] == ["z", "a", "m"]

    store.persist_ontology(Ontology(entities, list(reversed(rels)), {}))  # an upsert keeps the original position
    assert [r.id for r in store.query_all_relationships()] == ["z", "a", "m"]


def test_migrate_adds_the_seq_column_to_an_older_relationships_table(db_conn):
    db._execute(db_conn, "ALTER TABLE ontology_relationships DROP COLUMN seq")
    db.migrate(db_conn)
    assert db._fetch_one(db_conn, "SELECT count(seq) FROM ontology_relationships") == (0,)


def test_query_entities_by_ids_returns_the_known_ones(db_conn):
    store = StorageLayer(db_conn)
    store.persist_ontology(small_ontology())
    found = store.query_entities_by_ids(["1", "2", "nope"])
    assert sorted(found) == ["1", "2"] and found["1"].name == "orders"
    assert store.query_entities_by_ids([]) == {}


def test_connect_url_opens_an_autocommit_connection(db_url):
    conn = db.connect_url(db_url)
    try:
        db.migrate(conn)
        db._execute(conn, "INSERT INTO ontology_entities (id, name, type, source) VALUES ('1','a','EntityType','dbt')")
        other = db.connect_url(db_url)
        assert db._fetch_one(other, "SELECT count(*) FROM ontology_entities") == (1,)  # visible without commit()
        other.close()
    finally:
        conn.close()


# --- enrichment suggestions ---------------------------------------------------------------

from streamhouse_ontology.enrichment.models import Suggestion  # noqa: E402


def metric_suggestion(name="total", entity_id="1", **detail):
    return Suggestion("metric", "orders", entity_id,
                      {"name": name, "description": "d", "definition": "SUM(x)", "dimensions": [], **detail},
                      reasoning="why", confidence=0.8)


def test_approved_suggestions_are_stored_with_approval_and_read_back(db_conn):
    store = StorageLayer(db_conn)
    store.persist_ontology(small_ontology())
    join = Suggestion("join", "orders", "1", {"target": "x", "target_id": "2", "keys": [["a", "b"]]}, "names match", 0.9)
    store.persist_enrichments([join, metric_suggestion()])

    assert store.query_enrichments() == [join, metric_suggestion()]
    row = db._fetch_one(db_conn, "SELECT entity_id, suggestion_type, human_approved, approved_at IS NOT NULL "
                                 "FROM enrichment_metadata ORDER BY id LIMIT 1")
    assert row == ("1", "join", True, True)


def test_approving_the_same_suggestion_again_updates_it_instead_of_duplicating_it(db_conn):
    store = StorageLayer(db_conn)
    store.persist_ontology(small_ontology())
    store.persist_enrichments([metric_suggestion(description="first")])
    store.persist_enrichments([metric_suggestion("TOTAL", description="second")])  # same metric, other case
    (stored,) = store.query_enrichments()
    assert stored.detail["description"] == "second" and count(db_conn, "enrichment_metadata") == 1


def test_different_suggestions_for_one_entity_are_all_kept(db_conn):
    store = StorageLayer(db_conn)
    store.persist_ontology(small_ontology())
    store.persist_enrichments([metric_suggestion("a"), metric_suggestion("b")])
    assert count(db_conn, "enrichment_metadata") == 2


def test_enrichment_of_an_unknown_entity_fails_and_stores_nothing(db_conn):
    store = StorageLayer(db_conn)
    store.persist_ontology(small_ontology())
    with pytest.raises(psycopg.errors.ForeignKeyViolation):
        store.persist_enrichments([metric_suggestion("a"), metric_suggestion("b", entity_id="ghost")])
    assert count(db_conn, "enrichment_metadata") == 0


def test_migrate_adds_the_fingerprint_column_to_an_older_enrichment_table(db_conn):
    db._execute(db_conn, "DROP INDEX idx_enrichment_unique")
    db._execute(db_conn, "ALTER TABLE enrichment_metadata DROP COLUMN fingerprint")
    db.migrate(db_conn)
    assert db._fetch_one(db_conn, "SELECT count(fingerprint) FROM enrichment_metadata") == (0,)


def test_migrate_adds_the_table_name_column_to_an_older_flink_metadata_table(db_conn):
    db._execute(db_conn, "ALTER TABLE flink_metadata DROP COLUMN table_name")
    db.migrate(db_conn)
    assert db._fetch_all(db_conn, "SELECT table_name FROM flink_metadata") == []


def test_the_cluster_table_name_survives_a_round_trip(db_conn):
    store = StorageLayer(db_conn)
    ontology = small_ontology()
    ontology.flink_metadata["1"] = FlinkMetadata(entity_id="1", primary_key=[], topic_name="orders",
                                                 table_name="cdc.public.orders")
    store.persist_ontology(ontology)
    assert store.query_flink_metadata("1").table_name == "cdc.public.orders"
    assert store.load_ontology().flink_metadata["1"].table_name == "cdc.public.orders"
    assert store.query_all_flink_metadata()["1"].table_name == "cdc.public.orders"
