import psycopg
import pytest

from streamhouse_ontology.embedding.pipeline import (
    EMBEDDING_DIM,
    EmbeddingConfig,
    EmbeddingConfigError,
    EmbeddingError,
    EmbeddingPipeline,
    OpenAIEncoder,
    embedding_config_from_env,
    embedding_text,
)
from streamhouse_ontology.ontology.models import Entity, Ontology
from streamhouse_ontology.storage import db
from streamhouse_ontology.storage.queries import StorageLayer
from tests.fakes import FakeEncoder


def entity(id_, name, description="", type_="EntityType"):
    return Entity(id=id_, name=name, type=type_, description=description, source="dbt")


@pytest.fixture
def store(db_conn):
    return StorageLayer(db_conn)


def persisted(store, *entities):
    store.persist_ontology(Ontology(list(entities), [], {}))
    return list(entities)


# --- embedding_text -----------------------------------------------------------------------

@pytest.mark.parametrize(
    "name,description,expected",
    [
        ("orders", "Customer orders", "orders: Customer orders"),
        ("orders", "", "orders"),
        ("orders", "   \n", "orders"),
        ("order_id", "Order identifier", "order id: Order identifier"),
        ("customerEmail", "", "customer Email"),
        ("HTTPStatusCode", "", "HTTP Status Code"),
        ("$rowtime", "", "rowtime"),
        ("_", "", "_"),
    ],
)
def test_embedding_text_is_the_humanized_name_plus_the_description_when_there_is_one(name, description, expected):
    assert embedding_text(entity("1", name, description)) == expected


def test_embedding_text_is_never_empty():
    assert embedding_text(entity("1", "x"))


# --- pipeline with a fake encoder ---------------------------------------------------------

def test_embed_and_store_writes_one_384_dimensional_row_per_entity(store, db_conn):
    entities = persisted(store, entity("1", "orders", "Customer orders"), entity("2", "revenue", "Total revenue", "ValueType"))
    pipeline = EmbeddingPipeline(encoder=FakeEncoder())

    assert pipeline.embed_and_store(entities, store) == 2

    assert db._fetch_one(db_conn, "SELECT count(*), min(vector_dims(embedding)), max(vector_dims(embedding)) "
                                  "FROM ontology_embeddings") == (2, 384, 384)
    assert db._fetch_one(db_conn, "SELECT description_text FROM ontology_embeddings WHERE entity_id = '1'") == (
        "orders: Customer orders",)


def test_stored_vector_is_what_the_encoder_produced(store):
    (e,) = persisted(store, entity("1", "orders", "Customer orders"))
    encoder = FakeEncoder()
    EmbeddingPipeline(encoder=encoder).embed_and_store([e], store)
    stored = store.query_embedding("1")
    expected = encoder.vector("orders: Customer orders")
    assert len(stored) == 384
    assert max(abs(a - b) for a, b in zip(stored, expected)) < 1e-6


def test_entity_without_a_description_is_embedded_from_its_name_and_found_by_search(store):
    entities = persisted(store, entity("1", "customer_email", "", "ValueType"), entity("2", "revenue", "Total revenue"))
    encoder = FakeEncoder()
    pipeline = EmbeddingPipeline(encoder=encoder)
    pipeline.embed_and_store(entities, store)

    assert store.query_embedding("1") is not None
    hits = store.query_similar_embeddings(encoder.vector("customer email"), limit=1)
    assert [e.id for e, _ in hits] == ["1"]


def test_all_texts_are_encoded_in_one_batch(store):
    entities = persisted(store, *[entity(str(i), f"t{i}") for i in range(5)])
    encoder = FakeEncoder()
    EmbeddingPipeline(encoder=encoder).embed_and_store(entities, store)
    assert len(encoder.calls) == 1 and len(encoder.calls[0]) == 5


def test_unchanged_entities_are_not_encoded_again_but_changed_ones_are(store):
    entities = persisted(store, entity("1", "orders", "Customer orders"), entity("2", "revenue", "Total revenue"))
    encoder = FakeEncoder()
    pipeline = EmbeddingPipeline(encoder=encoder)
    pipeline.embed_and_store(entities, store)

    assert pipeline.embed_and_store(entities, store) == 0
    assert len(encoder.calls) == 1  # nothing was encoded the second time

    entities[0].description = "Orders placed by customers"
    persisted(store, *entities)
    assert pipeline.embed_and_store(entities, store) == 1
    assert encoder.calls[-1] == ["orders: Orders placed by customers"]
    assert store.query_embedding("1") == pytest.approx(encoder.vector("orders: Orders placed by customers"), abs=1e-6)


def test_a_wrong_embedding_size_is_rejected_and_nothing_is_stored(store, db_conn):
    entities = persisted(store, entity("1", "orders"))
    with pytest.raises(ValueError, match="384"):
        EmbeddingPipeline(encoder=FakeEncoder(dim=10)).embed_and_store(entities, store)
    assert db._fetch_one(db_conn, "SELECT count(*) FROM ontology_embeddings") == (0,)


def test_embedding_entities_that_are_not_stored_fails_and_stores_nothing(store, db_conn):
    persisted(store, entity("1", "orders"))
    entities = [entity("1", "orders"), entity("ghost", "ghost")]
    with pytest.raises(psycopg.errors.ForeignKeyViolation):
        EmbeddingPipeline(encoder=FakeEncoder()).embed_and_store(entities, store)
    assert db._fetch_one(db_conn, "SELECT count(*) FROM ontology_embeddings") == (0,)


def test_nothing_to_embed_does_not_call_the_encoder(store):
    encoder = FakeEncoder()
    assert EmbeddingPipeline(encoder=encoder).embed_and_store([], store) == 0
    assert encoder.calls == []


def test_embed_returns_a_query_vector():
    vector = EmbeddingPipeline(encoder=FakeEncoder()).embed("revenue metrics")
    assert len(vector) == 384 and all(isinstance(x, float) for x in vector)


# --- the served model: configuration and the HTTP encoder ----------------------------------

ENV = {"EMBEDDING_URL": "http://host:7999/v1", "EMBEDDING_MODEL": "bge-small-en-v1.5-8bit"}


def test_config_reads_the_endpoint_and_model_from_the_environment():
    config = embedding_config_from_env({**ENV, "EMBEDDING_API_KEY": "secret-key", "EMBEDDING_DIM": "1536"})
    assert (config.url, config.model, config.api_key, config.dim) == ("http://host:7999/v1", "bge-small-en-v1.5-8bit", "secret-key", 1536)
    assert "secret-key" not in repr(config)


def test_custom_embedding_dimension_accepted_when_configured():
    config = EmbeddingConfig(url="http://host:7999/v1", model="text-embedding-3-small", dim=1536)
    pipeline = EmbeddingPipeline(config=config, encoder=FakeEncoder(dim=1536))
    vec = pipeline.embed("test query")
    assert len(vec) == 1536


def test_config_api_key_is_optional():
    assert embedding_config_from_env(ENV).api_key == "not-needed"


def test_config_arguments_override_the_environment():
    config = embedding_config_from_env(ENV, url="http://other/v1", model="other-model")
    assert (config.url, config.model) == ("http://other/v1", "other-model")


@pytest.mark.parametrize("missing", ["EMBEDDING_URL", "EMBEDDING_MODEL"])
def test_config_without_an_endpoint_or_model_names_the_variable_to_set(missing):
    env = {k: v for k, v in ENV.items() if k != missing}
    with pytest.raises(EmbeddingConfigError, match=missing):
        embedding_config_from_env(env)


def test_a_pipeline_without_an_endpoint_fails_when_created_not_when_first_used(monkeypatch):
    monkeypatch.delenv("EMBEDDING_URL", raising=False)
    with pytest.raises(EmbeddingConfigError, match="EMBEDDING_URL"):
        EmbeddingPipeline()


def test_a_pipeline_is_built_from_the_environment(monkeypatch, mocker):
    for name, value in ENV.items():
        monkeypatch.setenv(name, value)
    client = mocker.patch("streamhouse_ontology.embedding.pipeline.OpenAI")
    EmbeddingPipeline()
    assert client.call_args.kwargs["base_url"] == "http://host:7999/v1"


def _response(mocker, vectors):
    """An embeddings response whose items arrive out of order, as the API allows."""
    items = [mocker.Mock(index=i, embedding=v) for i, v in enumerate(vectors)]
    return mocker.Mock(data=list(reversed(items)))


def test_the_encoder_returns_vectors_in_input_order(mocker):
    client = mocker.Mock()
    client.embeddings.create.return_value = _response(mocker, [[1.0, 0.0], [0.0, 1.0]])
    vectors = OpenAIEncoder(EmbeddingConfig(url="u", model="m"), client=client)(["a", "b"])
    assert vectors == [[1.0, 0.0], [0.0, 1.0]]
    client.embeddings.create.assert_called_once_with(model="m", input=["a", "b"])


def test_the_encoder_sends_large_inputs_in_batches(mocker):
    client = mocker.Mock()
    client.embeddings.create.side_effect = lambda model, input: _response(mocker, [[float(len(s))] for s in input])
    encoder = OpenAIEncoder(EmbeddingConfig(url="u", model="m"), client=client, batch_size=2)
    assert encoder(["a", "bb", "ccc"]) == [[1.0], [2.0], [3.0]]
    assert [c.kwargs["input"] for c in client.embeddings.create.call_args_list] == [["a", "bb"], ["ccc"]]


def test_an_unreachable_server_is_reported_cleanly_without_the_key(mocker):
    import httpx
    import openai
    client = mocker.Mock()
    client.embeddings.create.side_effect = openai.APIConnectionError(request=httpx.Request("POST", "http://host/v1"))
    encoder = OpenAIEncoder(EmbeddingConfig(url="http://host/v1", model="m", api_key="secret-key"), client=client)
    with pytest.raises(EmbeddingError, match="http://host/v1") as info:
        encoder(["a"])
    assert "secret-key" not in str(info.value)


def test_a_server_error_is_reported_with_its_status(mocker):
    import httpx
    import openai
    request = httpx.Request("POST", "http://host/v1")
    client = mocker.Mock()
    client.embeddings.create.side_effect = openai.NotFoundError(
        "model not found", response=httpx.Response(404, request=request), body=None)
    with pytest.raises(EmbeddingError, match="404"):
        OpenAIEncoder(EmbeddingConfig(url="http://host/v1", model="nope"), client=client)(["a"])


# --- storage side: embeddings and similarity ----------------------------------------------

def unit_vector(index):
    return [1.0 if i == index else 0.0 for i in range(384)]


def test_query_similar_embeddings_orders_by_cosine_similarity_and_honours_the_limit(store):
    a, b, c = persisted(store, entity("a", "alpha"), entity("b", "beta"), entity("c", "gamma"))
    store.upsert_embeddings([
        ("a", unit_vector(0), "alpha"),
        ("b", [1.0 if i < 2 else 0.0 for i in range(384)], "beta"),  # 45 degrees from unit_vector(0)
        ("c", unit_vector(5), "gamma"),
    ])
    hits = store.query_similar_embeddings(unit_vector(0), limit=2)
    assert [(e.id, round(score, 3)) for e, score in hits] == [("a", 1.0), ("b", 0.707)]
    assert len(store.query_similar_embeddings(unit_vector(0), limit=10)) == 3


def test_query_similar_embeddings_on_an_empty_table_returns_nothing(store):
    assert store.query_similar_embeddings(unit_vector(0)) == []


def test_upsert_embeddings_replaces_an_existing_row(store):
    persisted(store, entity("a", "alpha"))
    store.upsert_embeddings([("a", unit_vector(0), "old")])
    store.upsert_embeddings([("a", unit_vector(1), "new")])
    assert store.query_embedding("a") == unit_vector(1)
    assert store.query_embedding_texts(["a", "zzz"]) == {"a": "new"}


def test_query_embedding_of_an_unknown_entity_is_none(store):
    assert store.query_embedding("nope") is None


def test_replace_ontology_drops_embeddings_of_removed_entities_only(store):
    persisted(store, entity("a", "alpha"), entity("b", "beta"))
    store.upsert_embeddings([("a", unit_vector(0), "alpha"), ("b", unit_vector(1), "beta")])
    store.replace_ontology(Ontology([entity("a", "alpha")], [], {}))
    assert store.query_embedding("a") is not None and store.query_embedding("b") is None


# --- the served model (skipped when EMBEDDING_URL is not set or the server is down) ---------

@pytest.fixture(scope="module")
def real_pipeline():
    try:
        pipeline = EmbeddingPipeline()
        pipeline.embed("warm up")
    except EmbeddingError as exc:  # no endpoint configured, or the server is not running
        pytest.skip(f"embedding model not available: {exc}")
    return pipeline


def test_real_model_embeds_entities_with_384_dimensions(real_pipeline, store, db_conn):
    entities = persisted(store, entity("1", "orders", "Customer orders"), entity("2", "revenue", "Total revenue amount"))
    real_pipeline.embed_and_store(entities, store)
    assert db._fetch_one(db_conn, "SELECT vector_dims(embedding) FROM ontology_embeddings WHERE entity_id = '1'") == (384,)


def test_real_model_search_finds_the_right_concept_even_without_a_description(real_pipeline, store):
    entities = persisted(
        store,
        entity("rev", "revenue", "Total revenue amount", "ValueType"),
        entity("tmp", "temperature", "Sensor temperature reading", "ValueType"),
        entity("mail", "customer_email", "", "ValueType"),  # name only
        entity("ord", "orders", "Customer orders placed on the website"),
    )
    real_pipeline.embed_and_store(entities, store)

    def top(query):
        return store.query_similar_embeddings(real_pipeline.embed(query), limit=1)[0][0].id

    assert top("money earned") == "rev"
    assert top("how hot is it") == "tmp"
    assert top("email address of the customer") == "mail"
