import json
import logging

import pytest
import requests

from streamhouse_ontology.extractors.schema_registry_extractor import (
    SchemaRegistryError,
    SchemaRegistryExtractor,
    subject_topic,
)

ORDER_AVRO = {
    "type": "record", "name": "Order", "namespace": "com.example", "doc": "A customer order",
    "fields": [
        {"name": "order_id", "type": "long", "doc": "Key"},
        {"name": "customer_id", "type": "long"},
        {"name": "amount", "type": {"type": "bytes", "logicalType": "decimal", "precision": 10, "scale": 2}},
        {"name": "note", "type": ["null", "string"]},
    ],
}


def registry(mocker, body, status_error=None):
    """Patch requests.get to return `body` (a dict) as JSON."""
    response = mocker.Mock()
    response.json.return_value = body
    if status_error:
        response.raise_for_status.side_effect = status_error
    return mocker.patch("requests.get", return_value=response)


def avro_body(schema=ORDER_AVRO, **extra):
    return {"subject": "orders-value", "version": 3, "schema": json.dumps(schema), **extra}


def extract(mocker, body=None, subject="orders-value", **kwargs):
    registry(mocker, body or avro_body())
    return SchemaRegistryExtractor("http://sr:8081", **kwargs).extract(subject)


def edge(relationships, source, target):
    return next(r for r in relationships if r.source_entity_id == source and r.target_entity_id == target)


def test_avro_subject_becomes_a_record_entity_with_field_entities(mocker):
    entities, relationships = extract(mocker)

    order = next(e for e in entities if e.name == "Order")
    assert (order.id, order.type, order.source, order.description) == (
        "schema_registry:orders-value", "EntityType", "schema_registry", "A customer order")
    order_id = next(e for e in entities if e.name == "order_id")
    assert (order_id.id, order_id.type, order_id.description) == ("schema_registry:orders-value.order_id", "ValueType", "Key")
    assert [e.name for e in entities] == ["Order", "order_id", "customer_id", "amount", "note"]
    assert {r.type for r in relationships} == {"has_field"}
    assert len({e.id for e in entities}) == len(entities)


def test_has_field_edges_carry_types_logical_types_and_nullability(mocker):
    _, relationships = extract(mocker)
    amount = edge(relationships, "schema_registry:orders-value", "schema_registry:orders-value.amount")
    assert amount.metadata == {"data_type": "bytes", "flink_type": "DECIMAL(10, 2)", "nullable": False,
                               "logical_type": "decimal"}
    note = edge(relationships, "schema_registry:orders-value", "schema_registry:orders-value.note")
    assert (note.metadata["data_type"], note.metadata["nullable"], note.metadata["logical_type"]) == ("string", True, None)


def test_schema_type_defaults_to_avro_when_absent(mocker):
    entities, _ = extract(mocker, avro_body())  # no schemaType key
    assert entities[0].name == "Order"


def test_nested_record_gets_its_own_entity_and_a_reference_from_the_field(mocker):
    schema = {"type": "record", "name": "Order", "fields": [
        {"name": "id", "type": "long"},
        {"name": "address", "type": {"type": "record", "name": "Address", "doc": "Where", "fields": [
            {"name": "city", "type": "string"}]}},
    ]}
    entities, relationships = extract(mocker, avro_body(schema))

    address = next(e for e in entities if e.name == "Address")
    assert (address.id, address.type, address.description) == ("schema_registry:orders-value#address", "EntityType", "Where")
    city = next(e for e in entities if e.name == "city")
    assert city.id == "schema_registry:orders-value#address.city"
    assert edge(relationships, address.id, city.id).type == "has_field"
    ref = edge(relationships, "schema_registry:orders-value.address", address.id)
    assert (ref.type, ref.metadata["container"]) == ("references", None)
    assert edge(relationships, "schema_registry:orders-value", "schema_registry:orders-value.address").metadata[
        "flink_type"] == "ROW<city STRING>"
    assert len({e.id for e in entities}) == len(entities) and len({r.id for r in relationships}) == len(relationships)


def test_array_of_records_reference_records_its_container(mocker):
    schema = {"type": "record", "name": "Order", "fields": [
        {"name": "lines", "type": {"type": "array", "items": {
            "type": "record", "name": "Line", "fields": [{"name": "sku", "type": "string"}]}}}]}
    _, relationships = extract(mocker, avro_body(schema))
    ref = edge(relationships, "schema_registry:orders-value.lines", "schema_registry:orders-value#lines")
    assert ref.metadata["container"] == "array"


def test_json_schema_subject(mocker):
    schema = {"title": "Order", "type": "object", "required": ["id"],
              "properties": {"id": {"type": "integer"}, "at": {"type": "string", "format": "date-time"}}}
    body = {"subject": "orders-value", "schemaType": "JSON", "schema": json.dumps(schema)}
    entities, relationships = extract(mocker, body)
    assert [e.name for e in entities] == ["Order", "id", "at"]
    at = edge(relationships, "schema_registry:orders-value", "schema_registry:orders-value.at")
    assert (at.metadata["flink_type"], at.metadata["logical_type"], at.metadata["nullable"]) == (
        "TIMESTAMP_LTZ(3)", "date-time", True)


def test_json_schema_without_title_is_named_after_the_topic(mocker):
    body = {"schemaType": "JSON", "schema": json.dumps({"type": "object", "properties": {"id": {"type": "integer"}}})}
    entities, _ = extract(mocker, body, subject="orders-value")
    assert entities[0].name == "orders"


def test_protobuf_subject_is_extracted(mocker):
    proto = """
    syntax = "proto3";
    package com.example;
    // Customer Order
    message Order {
      int64 order_id = 1;
      string customer_id = 2;
      double amount = 3;
      Address shipping_address = 4;
    }
    message Address {
      string city = 1;
    }
    """
    body = {"subject": "orders-value", "schemaType": "PROTOBUF", "schema": proto}
    entities, relationships = extract(mocker, body)
    order = next(e for e in entities if e.name == "Order")
    assert order.id == "schema_registry:orders-value"
    assert order.description == "Customer Order"
    assert [e.name for e in entities[:4]] == ["Order", "order_id", "customer_id", "amount"]
    ref = edge(relationships, "schema_registry:orders-value.shipping_address", "schema_registry:orders-value#shipping_address")
    assert ref.type == "references"


def test_unsupported_schema_type_is_skipped_with_a_warning(mocker, caplog):
    body = {"schemaType": "XML", "schema": "<schema/>"}
    with caplog.at_level(logging.WARNING):
        assert extract(mocker, body) == ([], [])
    assert "XML" in caplog.text and "orders-value" in caplog.text


def test_schema_that_is_not_a_record_is_skipped_with_a_warning(mocker, caplog):
    with caplog.at_level(logging.WARNING):
        assert extract(mocker, {"schema": json.dumps("string")}) == ([], [])
    assert "orders-value" in caplog.text


# --- HTTP ---------------------------------------------------------------------------------

def test_requests_the_latest_version_with_basic_auth(mocker):
    get = registry(mocker, avro_body())
    SchemaRegistryExtractor("http://sr:8081/", api_key="k", api_secret="s").extract("orders-value")
    (url,), kwargs = get.call_args
    assert url == "http://sr:8081/subjects/orders-value/versions/latest"
    assert kwargs["auth"] == ("k", "s")
    assert kwargs["timeout"] > 0


def test_no_auth_without_credentials_and_subject_is_url_quoted(mocker):
    get = registry(mocker, avro_body())
    SchemaRegistryExtractor("http://sr:8081").extract("a/b value")
    (url,), kwargs = get.call_args
    assert url == "http://sr:8081/subjects/a%2Fb%20value/versions/latest"
    assert kwargs["auth"] is None


@pytest.mark.parametrize(
    "status,fragment",
    [(404, "not found"), (401, "credentials"), (403, "credentials"), (500, "500")],
)
def test_http_errors_become_schema_registry_errors(mocker, status, fragment):
    error = requests.HTTPError(response=mocker.Mock(status_code=status))
    registry(mocker, {}, status_error=error)
    with pytest.raises(SchemaRegistryError, match=fragment) as exc:
        SchemaRegistryExtractor("http://sr:8081").extract("orders-value")
    assert "orders-value" in str(exc.value)


def test_connection_failure_becomes_a_schema_registry_error(mocker):
    mocker.patch("requests.get", side_effect=requests.ConnectionError("refused"))
    with pytest.raises(SchemaRegistryError, match="http://sr:8081"):
        SchemaRegistryExtractor("http://sr:8081").extract("orders-value")


@pytest.mark.parametrize("body", [{}, {"schema": "{not json"}, {"schema": None}])
def test_malformed_registry_responses_become_schema_registry_errors(mocker, body):
    registry(mocker, body)
    with pytest.raises(SchemaRegistryError, match="orders-value"):
        SchemaRegistryExtractor("http://sr:8081").extract("orders-value")


def test_non_json_response_becomes_a_schema_registry_error(mocker):
    response = mocker.Mock()
    response.json.side_effect = ValueError("no json")
    mocker.patch("requests.get", return_value=response)
    with pytest.raises(SchemaRegistryError, match="orders-value"):
        SchemaRegistryExtractor("http://sr:8081").extract("orders-value")


# --- subject -> topic ---------------------------------------------------------------------

@pytest.mark.parametrize(
    "subject,topic",
    [("orders-value", "orders"), ("orders-key", "orders"), ("orders", "orders"),
     ("my-value-value", "my-value"), ("com.example.Order", "com.example.Order")],
)
def test_subject_topic_strips_the_topic_name_strategy_suffix(subject, topic):
    assert subject_topic(subject) == topic


def test_iri_is_namespace_qualified_record_and_field(mocker):
    entities, _ = extract(mocker)
    by_id = {e.id: e for e in entities}
    assert by_id["schema_registry:orders-value"].iri == "com.example.Order"
    assert by_id["schema_registry:orders-value.order_id"].iri == "com.example.Order.order_id"


def test_iri_without_namespace_is_the_record_name(mocker):
    schema = {**ORDER_AVRO}
    del schema["namespace"]
    entities, _ = extract(mocker, avro_body(schema))
    assert entities[0].iri == "Order"
