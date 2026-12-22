"""Parse Avro and JSON Schema into one neutral record/field structure, with a Flink SQL type per field.

`data_type` keeps the source schema's own wording (`long`, `array<string>`, `record:Address`);
`flink_type` is the matching Flink SQL type, or None when there is no faithful one (multi-type unions,
unresolved named types). Nullability is reported separately so callers can add NOT NULL themselves.
"""
from dataclasses import dataclass, field


@dataclass
class SchemaField:
    name: str
    data_type: str
    flink_type: str | None
    nullable: bool
    description: str = ""
    logical_type: str | None = None  # Avro logicalType or JSON Schema format
    nested: "SchemaRecord | None" = None  # the record/object this field (or its array/map items) holds
    container: str | None = None  # "array" or "map" when `nested` is wrapped in one


@dataclass
class SchemaRecord:
    name: str
    description: str = ""
    namespace: str | None = None
    fields: list[SchemaField] = field(default_factory=list)


@dataclass
class _Type:
    """Result of resolving one type expression."""
    data_type: str
    flink_type: str | None = None
    nullable: bool = False
    logical_type: str | None = None
    nested: SchemaRecord | None = None
    container: str | None = None


def _row(record: SchemaRecord) -> str | None:
    """ROW<a INT, b STRING> for a record, or None if any field has no Flink type."""
    if any(f.flink_type is None for f in record.fields):
        return None
    return "ROW<" + ", ".join(f"{f.name} {f.flink_type}" for f in record.fields) + ">"


def _wrap(kind: str, inner: _Type) -> _Type:
    """array<...> / map<...> around an item type."""
    flink = None
    if inner.flink_type:
        flink = f"ARRAY<{inner.flink_type}>" if kind == "array" else f"MAP<STRING, {inner.flink_type}>"
    return _Type(f"{kind}<{inner.data_type}>", flink, nested=inner.nested,
                 container=kind if inner.nested else None)


# --- Avro ---------------------------------------------------------------------------------

_AVRO_PRIMITIVES = {
    "string": "STRING", "int": "INT", "long": "BIGINT", "float": "FLOAT", "double": "DOUBLE",
    "boolean": "BOOLEAN", "bytes": "BYTES", "null": "NULL",
}
_AVRO_LOGICAL = {
    "timestamp-millis": "TIMESTAMP_LTZ(3)", "timestamp-micros": "TIMESTAMP_LTZ(6)",
    "local-timestamp-millis": "TIMESTAMP(3)", "local-timestamp-micros": "TIMESTAMP(6)",
    "date": "DATE", "time-millis": "TIME(3)", "time-micros": "TIME(6)", "uuid": "STRING",
}


def parse_avro(schema, default_name: str = "") -> SchemaRecord | None:
    """The top-level record of an Avro schema (already JSON-decoded), or None if it is not a record."""
    if not (isinstance(schema, dict) and schema.get("type") == "record"):
        return None
    return _Avro().record(schema, None, default_name)


class _Avro:
    def __init__(self) -> None:
        self.named: dict[str, dict] = {}  # full and simple names of the named types seen so far
        self.expanding: list[str] = []  # records being parsed, to stop recursive types

    def record(self, schema: dict, enclosing_ns: str | None, default_name: str = "") -> SchemaRecord:
        name = schema.get("name") or default_name
        namespace = name.rsplit(".", 1)[0] if "." in name else schema.get("namespace", enclosing_ns)
        simple = name.rsplit(".", 1)[-1]
        full = f"{namespace}.{simple}" if namespace else simple
        self._register(simple, full, schema)
        self.expanding.append(full)
        fields = [self._field(f, namespace) for f in schema.get("fields", []) if isinstance(f, dict)]
        self.expanding.pop()
        return SchemaRecord(simple, schema.get("doc", ""), namespace, fields)

    def _register(self, simple: str, full: str, schema: dict) -> None:
        self.named[full] = schema
        self.named.setdefault(simple, schema)

    def _field(self, f: dict, ns: str | None) -> SchemaField:
        t = self._type(f.get("type"), ns)
        return SchemaField(f.get("name", ""), t.data_type, t.flink_type, t.nullable, f.get("doc", ""),
                           t.logical_type, t.nested, t.container)

    def _type(self, t, ns: str | None) -> _Type:
        if isinstance(t, list):
            return self._union(t, ns)
        if isinstance(t, str):
            return self._named_or_primitive(t, ns)
        if not isinstance(t, dict):
            return _Type(str(t))
        kind = t.get("type")
        if isinstance(kind, (dict, list)):
            return self._type(kind, ns)
        if kind == "record":
            return self._record_type(self.record(t, ns))
        if kind == "array":
            return _wrap("array", self._type(t.get("items"), ns))
        if kind == "map":
            return _wrap("map", self._type(t.get("values"), ns))
        if kind == "enum":
            self._register(t.get("name", ""), self._full(t, ns), t)
            return _Type(f"enum:{t.get('name', '')}", "STRING")
        if kind == "fixed" and not t.get("logicalType"):
            self._register(t.get("name", ""), self._full(t, ns), t)
            return _Type(f"fixed:{t.get('name', '')}", f"BINARY({t.get('size')})")
        base = self._named_or_primitive(kind, ns) if isinstance(kind, str) else _Type(str(kind))
        logical = t.get("logicalType")
        if not logical:
            return base
        return _Type(base.data_type, self._logical(logical, t) or base.flink_type, logical_type=logical)

    @staticmethod
    def _full(t: dict, ns: str | None) -> str:
        name = t.get("name", "")
        return name if "." in name else f"{t.get('namespace', ns)}.{name}" if t.get("namespace", ns) else name

    @staticmethod
    def _logical(logical: str, t: dict) -> str | None:
        if logical == "decimal" and t.get("precision"):
            return f"DECIMAL({t['precision']}, {t.get('scale', 0)})"
        return _AVRO_LOGICAL.get(logical)

    def _union(self, members: list, ns: str | None) -> _Type:
        non_null = [m for m in members if m != "null"]
        nullable = len(non_null) != len(members)
        if len(non_null) == 1:
            t = self._type(non_null[0], ns)
            t.nullable = nullable
            return t
        if not non_null:
            return _Type("null", "NULL", nullable=True)
        names = ",".join(self._type(m, ns).data_type for m in non_null)
        return _Type(f"union<{names}>", None, nullable=nullable)

    def _named_or_primitive(self, name: str, ns: str | None) -> _Type:
        if name in _AVRO_PRIMITIVES:
            return _Type(name, _AVRO_PRIMITIVES[name])
        schema = self.named.get(f"{ns}.{name}") or self.named.get(name)
        if schema is None:
            return _Type(name)  # defined in another subject (schema reference): keep the name only
        simple = schema.get("name", name).rsplit(".", 1)[-1]
        kind = schema.get("type")
        if kind == "record":
            full = self._full(schema, ns)
            if full in self.expanding:  # recursive type: do not expand again
                return _Type(f"record:{simple}")
            return self._record_type(self.record(schema, ns))
        if kind == "enum":
            return _Type(f"enum:{simple}", "STRING")
        if kind == "fixed":
            return _Type(f"fixed:{simple}", f"BINARY({schema.get('size')})")
        return _Type(name)

    @staticmethod
    def _record_type(record: SchemaRecord) -> _Type:
        return _Type(f"record:{record.name}", _row(record), nested=record)


# --- JSON Schema --------------------------------------------------------------------------

_JSON_PRIMITIVES = {"string": "STRING", "integer": "BIGINT", "number": "DOUBLE", "boolean": "BOOLEAN", "null": "NULL"}
_JSON_FORMATS = {"date-time": "TIMESTAMP_LTZ(3)", "date": "DATE", "time": "TIME(3)"}


def parse_json_schema(schema, default_name: str = "") -> SchemaRecord | None:
    """The top-level object of a JSON Schema (already decoded), or None if it is not an object schema."""
    if not (isinstance(schema, dict) and (schema.get("type") == "object" or "properties" in schema)):
        return None
    return _Json(schema).record(schema, schema.get("title") or default_name)


class _Json:
    def __init__(self, root: dict) -> None:
        self.root = root
        self.expanding: list[str] = []  # $refs being parsed, to stop recursive schemas

    def record(self, obj: dict, name: str) -> SchemaRecord:
        required = set(obj.get("required", []))
        fields = []
        for prop_name, prop in (obj.get("properties") or {}).items():
            prop = prop if isinstance(prop, dict) else {}
            t = self._type(prop, prop_name)
            fields.append(SchemaField(prop_name, t.data_type, t.flink_type, t.nullable or prop_name not in required,
                                      prop.get("description", ""), t.logical_type, t.nested, t.container))
        return SchemaRecord(name, obj.get("description", ""), None, fields)

    def _resolve(self, ref: str) -> dict | None:
        node = self.root
        for part in ref.removeprefix("#/").split("/"):
            node = node.get(part) if isinstance(node, dict) else None
        return node if isinstance(node, dict) and ref.startswith("#/") else None

    def _type(self, prop: dict, hint: str) -> _Type:
        ref = prop.get("$ref")
        if ref:
            target = self._resolve(ref)
            name = ref.rsplit("/", 1)[-1]
            if target is None:
                return _Type(name)
            if ref in self.expanding:
                return _Type(f"object:{name}")
            self.expanding.append(ref)
            try:
                return self._type({**target, "title": target.get("title", name)}, name)
            finally:
                self.expanding.pop()
        for key in ("oneOf", "anyOf"):
            if key in prop:
                return self._choice(prop[key], hint)
        kind = prop.get("type")
        if isinstance(kind, list):
            non_null = [k for k in kind if k != "null"]
            if len(non_null) == 1:
                t = self._type({**prop, "type": non_null[0]}, hint)
                t.nullable = len(non_null) != len(kind)
                return t
            return _Type("|".join(map(str, kind)), None, nullable="null" in kind)
        if kind == "array":
            items = prop.get("items")
            return _wrap("array", self._type(items if isinstance(items, dict) else {}, hint))
        if kind == "object" or "properties" in prop:
            if not prop.get("properties"):
                return _Type("object")
            name = prop.get("title") or hint
            record = self.record(prop, name)
            return _Type(f"object:{name}", _row(record), nested=record)
        if kind in _JSON_PRIMITIVES:
            fmt = prop.get("format") if kind == "string" else None
            return _Type(kind, _JSON_FORMATS.get(fmt, _JSON_PRIMITIVES[kind]), logical_type=fmt)
        return _Type(str(kind))

    def _choice(self, members, hint: str) -> _Type:
        members = [m for m in members if isinstance(m, dict)]
        non_null = [m for m in members if m.get("type") != "null"]
        nullable = len(non_null) != len(members)
        if len(non_null) == 1:
            t = self._type(non_null[0], hint)
            t.nullable = nullable
            return t
        return _Type("oneOf", None, nullable=nullable)
