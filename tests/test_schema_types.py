import pytest

from streamhouse_ontology.extractors.schema_types import parse_avro, parse_json_schema, parse_protobuf


def avro(fields, **record):
    return {"type": "record", "name": "Order", "namespace": "com.example", **record, "fields": fields}


def field_map(record):
    return {f.name: f for f in record.fields}


# --- Avro ---------------------------------------------------------------------------------

def test_avro_record_name_doc_and_fields():
    rec = parse_avro(avro([{"name": "id", "type": "long", "doc": "the id"}], doc="An order"), "orders")
    assert (rec.name, rec.namespace, rec.description) == ("Order", "com.example", "An order")
    f = field_map(rec)["id"]
    assert (f.data_type, f.flink_type, f.nullable, f.description) == ("long", "BIGINT", False, "the id")


@pytest.mark.parametrize(
    "avro_type,flink",
    [("string", "STRING"), ("int", "INT"), ("long", "BIGINT"), ("float", "FLOAT"), ("double", "DOUBLE"),
     ("boolean", "BOOLEAN"), ("bytes", "BYTES")],
)
def test_avro_primitives_map_to_flink_types(avro_type, flink):
    f = field_map(parse_avro(avro([{"name": "c", "type": avro_type}]), "x"))["c"]
    assert (f.data_type, f.flink_type) == (avro_type, flink)


@pytest.mark.parametrize(
    "type_,logical,flink",
    [
        ({"type": "bytes", "logicalType": "decimal", "precision": 10, "scale": 2}, "decimal", "DECIMAL(10, 2)"),
        ({"type": "bytes", "logicalType": "decimal", "precision": 8}, "decimal", "DECIMAL(8, 0)"),
        ({"type": "long", "logicalType": "timestamp-millis"}, "timestamp-millis", "TIMESTAMP_LTZ(3)"),
        ({"type": "long", "logicalType": "timestamp-micros"}, "timestamp-micros", "TIMESTAMP_LTZ(6)"),
        ({"type": "long", "logicalType": "local-timestamp-millis"}, "local-timestamp-millis", "TIMESTAMP(3)"),
        ({"type": "int", "logicalType": "date"}, "date", "DATE"),
        ({"type": "int", "logicalType": "time-millis"}, "time-millis", "TIME(3)"),
        ({"type": "string", "logicalType": "uuid"}, "uuid", "STRING"),
    ],
)
def test_avro_logical_types_keep_the_base_type_and_map_to_flink(type_, logical, flink):
    f = field_map(parse_avro(avro([{"name": "c", "type": type_}]), "x"))["c"]
    assert f.logical_type == logical
    assert f.flink_type == flink
    assert f.data_type == type_["type"]


def test_unknown_logical_type_falls_back_to_the_base_type():
    f = field_map(parse_avro(avro([{"name": "c", "type": {"type": "long", "logicalType": "weird"}}]), "x"))["c"]
    assert (f.flink_type, f.logical_type) == ("BIGINT", "weird")


def test_nullable_union_is_unwrapped():
    rec = parse_avro(avro([{"name": "a", "type": ["null", "string"]}, {"name": "b", "type": ["long", "null"]}]), "x")
    a, b = field_map(rec)["a"], field_map(rec)["b"]
    assert (a.data_type, a.flink_type, a.nullable) == ("string", "STRING", True)
    assert (b.data_type, b.flink_type, b.nullable) == ("long", "BIGINT", True)


def test_multi_type_union_has_no_flink_type():
    f = field_map(parse_avro(avro([{"name": "c", "type": ["null", "int", "string"]}]), "x"))["c"]
    assert (f.data_type, f.flink_type, f.nullable) == ("union<int,string>", None, True)


def test_arrays_maps_enums_and_fixed():
    rec = parse_avro(avro([
        {"name": "tags", "type": {"type": "array", "items": "string"}},
        {"name": "attrs", "type": {"type": "map", "values": "long"}},
        {"name": "status", "type": {"type": "enum", "name": "Status", "symbols": ["A", "B"]}},
        {"name": "hash", "type": {"type": "fixed", "name": "Hash", "size": 16}},
    ]), "x")
    f = field_map(rec)
    assert (f["tags"].data_type, f["tags"].flink_type) == ("array<string>", "ARRAY<STRING>")
    assert (f["attrs"].data_type, f["attrs"].flink_type) == ("map<long>", "MAP<STRING, BIGINT>")
    assert (f["status"].data_type, f["status"].flink_type) == ("enum:Status", "STRING")
    assert (f["hash"].data_type, f["hash"].flink_type) == ("fixed:Hash", "BINARY(16)")


def test_nested_record_is_parsed_and_gives_a_row_type():
    inner = {"type": "record", "name": "Address", "doc": "Where", "fields": [
        {"name": "city", "type": "string"}, {"name": "zip", "type": ["null", "int"]}]}
    rec = parse_avro(avro([{"name": "address", "type": inner}]), "x")
    f = field_map(rec)["address"]
    assert f.data_type == "record:Address"
    assert f.flink_type == "ROW<city STRING, zip INT>"
    assert (f.nested.name, f.nested.description) == ("Address", "Where")
    assert [x.name for x in f.nested.fields] == ["city", "zip"]
    assert f.container is None


def test_nested_record_inside_nullable_union_and_array():
    inner = {"type": "record", "name": "Item", "fields": [{"name": "sku", "type": "string"}]}
    rec = parse_avro(avro([
        {"name": "maybe", "type": ["null", inner]},
        {"name": "items", "type": {"type": "array", "items": "Item"}},
    ]), "x")
    f = field_map(rec)
    assert f["maybe"].nullable and f["maybe"].nested.name == "Item"
    assert f["items"].data_type == "array<record:Item>"
    assert f["items"].flink_type == "ARRAY<ROW<sku STRING>>"
    assert f["items"].container == "array" and f["items"].nested.name == "Item"


def test_recursive_named_type_does_not_loop():
    node = {"type": "record", "name": "Node", "fields": [
        {"name": "value", "type": "int"}, {"name": "next", "type": ["null", "Node"]}]}
    rec = parse_avro(node, "x")
    nxt = field_map(rec)["next"]
    assert nxt.data_type == "record:Node" and nxt.nested is None and nxt.flink_type is None


def test_named_type_reference_to_an_earlier_record_is_resolved():
    addr = {"type": "record", "name": "Address", "fields": [{"name": "city", "type": "string"}]}
    rec = parse_avro(avro([{"name": "billing", "type": addr}, {"name": "shipping", "type": "Address"}]), "x")
    assert field_map(rec)["shipping"].flink_type == "ROW<city STRING>"


def test_unknown_named_type_keeps_its_name():
    f = field_map(parse_avro(avro([{"name": "c", "type": "com.other.Thing"}]), "x"))["c"]
    assert (f.data_type, f.flink_type) == ("com.other.Thing", None)


@pytest.mark.parametrize("schema", ["string", {"type": "array", "items": "int"}, ["null", "string"], None, 3])
def test_avro_schema_that_is_not_a_record_gives_none(schema):
    assert parse_avro(schema, "x") is None


# --- JSON Schema --------------------------------------------------------------------------

def test_json_schema_properties_required_and_descriptions():
    schema = {
        "title": "Order", "description": "An order", "type": "object",
        "properties": {
            "id": {"type": "integer", "description": "the id"},
            "name": {"type": "string"},
            "price": {"type": "number"},
            "paid": {"type": "boolean"},
        },
        "required": ["id", "name"],
    }
    rec = parse_json_schema(schema, "orders")
    assert (rec.name, rec.description) == ("Order", "An order")
    f = field_map(rec)
    assert [(n, f[n].flink_type, f[n].nullable) for n in ("id", "name", "price", "paid")] == [
        ("id", "BIGINT", False), ("name", "STRING", False), ("price", "DOUBLE", True), ("paid", "BOOLEAN", True)]
    assert f["id"].description == "the id"
    assert f["id"].data_type == "integer"


def test_json_schema_name_defaults_to_the_given_name():
    assert parse_json_schema({"type": "object", "properties": {}}, "orders").name == "orders"


@pytest.mark.parametrize(
    "prop,flink,logical",
    [
        ({"type": "string", "format": "date-time"}, "TIMESTAMP_LTZ(3)", "date-time"),
        ({"type": "string", "format": "date"}, "DATE", "date"),
        ({"type": "string", "format": "time"}, "TIME(3)", "time"),
        ({"type": "string", "format": "uuid"}, "STRING", "uuid"),
    ],
)
def test_json_schema_formats(prop, flink, logical):
    f = field_map(parse_json_schema({"type": "object", "properties": {"c": prop}}, "x"))["c"]
    assert (f.flink_type, f.logical_type) == (flink, logical)


def test_json_schema_nullable_forms():
    schema = {"type": "object", "required": ["a", "b", "c"], "properties": {
        "a": {"type": ["string", "null"]},
        "b": {"oneOf": [{"type": "null"}, {"type": "integer"}]},
        "c": {"anyOf": [{"type": "number"}, {"type": "null"}]},
    }}
    f = field_map(parse_json_schema(schema, "x"))
    assert [(f[n].flink_type, f[n].nullable) for n in "abc"] == [
        ("STRING", True), ("BIGINT", True), ("DOUBLE", True)]


def test_json_schema_array_nested_object_and_local_ref():
    schema = {
        "type": "object",
        "definitions": {"Addr": {"type": "object", "title": "Addr", "properties": {"city": {"type": "string"}}}},
        "properties": {
            "tags": {"type": "array", "items": {"type": "string"}},
            "addr": {"$ref": "#/definitions/Addr"},
            "lines": {"type": "array", "items": {"type": "object", "title": "Line",
                                                  "properties": {"sku": {"type": "string"}}}},
        },
    }
    f = field_map(parse_json_schema(schema, "x"))
    assert (f["tags"].data_type, f["tags"].flink_type) == ("array<string>", "ARRAY<STRING>")
    assert f["addr"].flink_type == "ROW<city STRING>" and f["addr"].nested.name == "Addr"
    assert f["lines"].flink_type == "ARRAY<ROW<sku STRING>>" and f["lines"].container == "array"


def test_json_schema_recursive_ref_does_not_loop():
    schema = {"type": "object", "definitions": {"N": {"type": "object", "properties": {
        "next": {"$ref": "#/definitions/N"}}}}, "properties": {"head": {"$ref": "#/definitions/N"}}}
    assert parse_json_schema(schema, "x") is not None


@pytest.mark.parametrize("schema", [{"type": "string"}, {"type": "array"}, [], None, "x"])
def test_json_schema_that_is_not_an_object_gives_none(schema):
    assert parse_json_schema(schema, "x") is None


# --- Protobuf -----------------------------------------------------------------------------

PROTO_ORDER = """
syntax = "proto3";

package com.example.orders;

// An order placed by a customer
message Order {
  // Unique order id
  int64 order_id = 1;
  string customer_id = 2; // Customer identifier
  double amount = 3;
  bool is_active = 4;
  bytes payload = 5;
  OrderStatus status = 6;
  Address shipping_address = 7;
  repeated string tags = 8;
  repeated Item items = 9;
  map<string, string> metadata = 10;
  google.protobuf.Timestamp created_at = 11;
  oneof payment {
    string credit_card = 12;
    string paypal_id = 13;
  }
}

enum OrderStatus {
  PENDING = 0;
  COMPLETED = 1;
  CANCELLED = 2;
}

message Address {
  string street = 1;
  string city = 2;
  int32 zip = 3;
}

message Item {
  string sku = 1;
  int32 quantity = 2;
}
"""


def test_protobuf_message_name_doc_and_fields():
    rec = parse_protobuf(PROTO_ORDER, "orders")
    assert rec is not None
    assert (rec.name, rec.namespace, rec.description) == ("Order", "com.example.orders", "An order placed by a customer")
    f = field_map(rec)
    assert f["order_id"].description == "Unique order id"
    assert f["customer_id"].description == "Customer identifier"
    assert (f["order_id"].data_type, f["order_id"].flink_type) == ("int64", "BIGINT")
    assert (f["amount"].data_type, f["amount"].flink_type) == ("double", "DOUBLE")
    assert (f["is_active"].data_type, f["is_active"].flink_type) == ("bool", "BOOLEAN")
    assert (f["payload"].data_type, f["payload"].flink_type) == ("bytes", "BYTES")


def test_protobuf_enums_well_known_and_nested_messages():
    rec = parse_protobuf(PROTO_ORDER, "orders")
    f = field_map(rec)
    assert (f["status"].data_type, f["status"].flink_type) == ("enum:OrderStatus", "STRING")
    assert (f["created_at"].flink_type, f["created_at"].logical_type) == ("TIMESTAMP_LTZ(3)", "timestamp")
    assert f["shipping_address"].flink_type == "ROW<street STRING, city STRING, zip INT>"
    assert f["shipping_address"].nested.name == "Address"


def test_protobuf_repeated_and_maps():
    rec = parse_protobuf(PROTO_ORDER, "orders")
    f = field_map(rec)
    assert (f["tags"].data_type, f["tags"].flink_type, f["tags"].container) == ("array<string>", "ARRAY<STRING>", "array")
    assert (f["items"].data_type, f["items"].flink_type, f["items"].container) == (
        "array<record:Item>", "ARRAY<ROW<sku STRING, quantity INT>>", "array")
    assert (f["metadata"].data_type, f["metadata"].flink_type, f["metadata"].container) == (
        "map<string, string>", "MAP<STRING, STRING>", "map")


def test_protobuf_oneof_fields_are_parsed():
    rec = parse_protobuf(PROTO_ORDER, "orders")
    f = field_map(rec)
    assert "credit_card" in f and f["credit_card"].flink_type == "STRING"
    assert "paypal_id" in f and f["paypal_id"].flink_type == "STRING"


def test_protobuf_picks_matching_root_message_by_default_name():
    proto = """
    syntax = "proto3";
    message User { int64 id = 1; }
    message Transaction { int64 tx_id = 1; }
    """
    rec = parse_protobuf(proto, "transaction-value")
    assert rec is not None and rec.name == "Transaction"


def test_protobuf_empty_or_non_message_returns_none():
    assert parse_protobuf("syntax = 'proto3';\npackage foo;", "x") is None
    assert parse_protobuf("", "x") is None
