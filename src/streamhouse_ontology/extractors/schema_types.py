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


# Build the Flink ROW type of a nested record, or give up when a field has no faithful Flink type.
def _row(record: SchemaRecord) -> str | None:
    """ROW<a INT, b STRING> for a record, or None if any field has no Flink type."""
    if any(f.flink_type is None for f in record.fields):
        return None
    return "ROW<" + ", ".join(f"{f.name} {f.flink_type}" for f in record.fields) + ">"


# Express arrays and maps in both source wording and Flink type while keeping the nested record.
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


# Entry point for Avro schemas, returning the top-level record or None for non-record schemas.
def parse_avro(schema, default_name: str = "") -> SchemaRecord | None:
    """The top-level record of an Avro schema (already JSON-decoded), or None if it is not a record."""
    if not (isinstance(schema, dict) and schema.get("type") == "record"):
        return None
    return _Avro().record(schema, None, default_name)


class _Avro:
    # Start with empty registries of named types and records in progress for one parse.
    def __init__(self) -> None:
        self.named: dict[str, dict] = {}  # full and simple names of the named types seen so far
        self.expanding: list[str] = []  # records being parsed, to stop recursive types

    # Parse an Avro record with its namespace, registering it so later fields can reference it by name.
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

    # Remember a named type under full and simple names so later references resolve.
    def _register(self, simple: str, full: str, schema: dict) -> None:
        self.named[full] = schema
        self.named.setdefault(simple, schema)

    # Convert one Avro field into the neutral SchemaField with its resolved type.
    def _field(self, f: dict, ns: str | None) -> SchemaField:
        t = self._type(f.get("type"), ns)
        return SchemaField(f.get("name", ""), t.data_type, t.flink_type, t.nullable, f.get("doc", ""),
                           t.logical_type, t.nested, t.container)

    # Resolve any Avro type expression into the neutral type, including logical types.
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

    # Build the fully qualified name of a named type from its own or the enclosing namespace.
    @staticmethod
    def _full(t: dict, ns: str | None) -> str:
        name = t.get("name", "")
        return name if "." in name else f"{t.get('namespace', ns)}.{name}" if t.get("namespace", ns) else name

    # Map Avro logical types (decimal, timestamps, dates) to the matching Flink SQL types.
    @staticmethod
    def _logical(logical: str, t: dict) -> str | None:
        if logical == "decimal" and t.get("precision"):
            return f"DECIMAL({t['precision']}, {t.get('scale', 0)})"
        return _AVRO_LOGICAL.get(logical)

    # Reduce unions to a nullable single type, or an untyped union when several types remain.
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

    # Resolve a type name to a primitive or an earlier-defined named type, stopping recursion.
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

    # Describe a nested record as a field type that carries the record for further emission.
    @staticmethod
    def _record_type(record: SchemaRecord) -> _Type:
        return _Type(f"record:{record.name}", _row(record), nested=record)


# --- JSON Schema --------------------------------------------------------------------------

_JSON_PRIMITIVES = {"string": "STRING", "integer": "BIGINT", "number": "DOUBLE", "boolean": "BOOLEAN", "null": "NULL"}
_JSON_FORMATS = {"date-time": "TIMESTAMP_LTZ(3)", "date": "DATE", "time": "TIME(3)"}


# Entry point for JSON Schema, returning the top-level object or None for non-object schemas.
def parse_json_schema(schema, default_name: str = "") -> SchemaRecord | None:
    """The top-level object of a JSON Schema (already decoded), or None if it is not an object schema."""
    if not (isinstance(schema, dict) and (schema.get("type") == "object" or "properties" in schema)):
        return None
    return _Json(schema).record(schema, schema.get("title") or default_name)


class _Json:
    # Keep the root document for $ref lookups and a stack to stop recursive references.
    def __init__(self, root: dict) -> None:
        self.root = root
        self.expanding: list[str] = []  # $refs being parsed, to stop recursive schemas

    # Parse an object schema into a record, treating properties not listed as required as nullable.
    def record(self, obj: dict, name: str) -> SchemaRecord:
        required = set(obj.get("required", []))
        fields = []
        for prop_name, prop in (obj.get("properties") or {}).items():
            prop = prop if isinstance(prop, dict) else {}
            t = self._type(prop, prop_name)
            fields.append(SchemaField(prop_name, t.data_type, t.flink_type, t.nullable or prop_name not in required,
                                      prop.get("description", ""), t.logical_type, t.nested, t.container))
        return SchemaRecord(name, obj.get("description", ""), None, fields)

    # Resolve a local $ref to its definition so referenced objects get expanded.
    def _resolve(self, ref: str) -> dict | None:
        node = self.root
        for part in ref.removeprefix("#/").split("/"):
            node = node.get(part) if isinstance(node, dict) else None
        return node if isinstance(node, dict) and ref.startswith("#/") else None

    # Resolve any JSON Schema property into the neutral type, expanding $ref, arrays and objects.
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

    # Reduce oneOf/anyOf to a nullable single type, or an untyped choice when several remain.
    def _choice(self, members, hint: str) -> _Type:
        members = [m for m in members if isinstance(m, dict)]
        non_null = [m for m in members if m.get("type") != "null"]
        nullable = len(non_null) != len(members)
        if len(non_null) == 1:
            t = self._type(non_null[0], hint)
            t.nullable = nullable
            return t
        return _Type("oneOf", None, nullable=nullable)


# --- Protobuf -----------------------------------------------------------------------------

import re

_PROTO_PRIMITIVES = {
    "string": "STRING", "bool": "BOOLEAN", "bytes": "BYTES",
    "double": "DOUBLE", "float": "FLOAT",
    "int32": "INT", "sint32": "INT", "sfixed32": "INT",
    "int64": "BIGINT", "sint64": "BIGINT", "sfixed64": "BIGINT",
    "uint32": "BIGINT", "fixed32": "BIGINT",
    "uint64": "BIGINT", "fixed64": "BIGINT",
}

_PROTO_WELL_KNOWN = {
    "google.protobuf.Timestamp": ("TIMESTAMP_LTZ(3)", "timestamp"),
    "Timestamp": ("TIMESTAMP_LTZ(3)", "timestamp"),
    "google.protobuf.Duration": ("STRING", "duration"),
    "Duration": ("STRING", "duration"),
    "google.protobuf.StringValue": ("STRING", None),
    "StringValue": ("STRING", None),
    "google.protobuf.Int32Value": ("INT", None),
    "Int32Value": ("INT", None),
    "google.protobuf.Int64Value": ("BIGINT", None),
    "Int64Value": ("BIGINT", None),
    "google.protobuf.FloatValue": ("FLOAT", None),
    "FloatValue": ("FLOAT", None),
    "google.protobuf.DoubleValue": ("DOUBLE", None),
    "DoubleValue": ("DOUBLE", None),
    "google.protobuf.BoolValue": ("BOOLEAN", None),
    "BoolValue": ("BOOLEAN", None),
    "google.protobuf.BytesValue": ("BYTES", None),
    "BytesValue": ("BYTES", None),
}


# Entry point for Protobuf schemas, returning the root message or None when none is found.
def parse_protobuf(proto_text: str, default_name: str = "") -> SchemaRecord | None:
    """The root record of a Protobuf schema (.proto text), or None if no message is found."""
    if not isinstance(proto_text, str) or not proto_text.strip():
        return None
    return _Protobuf(proto_text).root_record(default_name)


class _Protobuf:
    # Index the proto text's package, messages and enums once so fields can be resolved by name.
    def __init__(self, text: str) -> None:
        self.raw = text
        self.namespace: str | None = None
        self.messages: dict[str, dict] = {}
        self.enums: dict[str, dict] = {}
        self.expanding: list[str] = []
        self._parse()

    # Read the package name and collect all message and enum blocks from the proto text.
    def _parse(self) -> None:
        if m := re.search(r"^\s*package\s+([a-zA-Z0-9_.]+)\s*;", self.raw, re.MULTILINE):
            self.namespace = m.group(1)
        self._extract_blocks(self.raw, prefix="")

    # Scan proto text for messages and enums with their leading comments, recursing into nested ones.
    def _extract_blocks(self, text: str, prefix: str) -> None:
        i = 0
        n = len(text)
        current_comment: list[str] = []

        while i < n:
            if text[i].isspace():
                i += 1
                continue

            if text[i:i + 2] == "//":
                end = text.find("\n", i)
                end = n if end == -1 else end
                comment_line = text[i + 2:end].strip()
                if comment_line:
                    current_comment.append(comment_line)
                i = end
                continue

            if text[i:i + 2] == "/*":
                end = text.find("*/", i)
                end = n if end == -1 else end + 2
                comment_body = text[i + 2:end - 2].strip()
                lines = [re.sub(r"^\s*\*+\s?", "", line).strip() for line in comment_body.splitlines()]
                current_comment.extend(line for line in lines if line)
                i = end
                continue

            rest = text[i:]
            msg_match = re.match(r"^message\s+([A-Za-z0-9_]+)\s*\{", rest)
            enum_match = re.match(r"^enum\s+([A-Za-z0-9_]+)\s*\{", rest)

            if msg_match:
                name = msg_match.group(1)
                full_name = f"{prefix}.{name}" if prefix else name
                doc = " ".join(current_comment)
                current_comment = []
                brace_start = i + msg_match.end() - 1
                body_start = brace_start + 1
                depth = 1
                j = body_start
                while j < n and depth > 0:
                    if text[j] == "{" and text[j - 1:j + 1] not in ("'{", '"{'):
                        depth += 1
                    elif text[j] == "}" and text[j - 1:j + 1] not in ("'}", '"}'):
                        depth -= 1
                    j += 1
                body = text[body_start:j - 1]
                self.messages[full_name] = {"name": name, "full_name": full_name, "doc": doc, "body": body}
                self.messages.setdefault(name, self.messages[full_name])
                self._extract_blocks(body, prefix=full_name)
                i = j
                continue

            if enum_match:
                name = enum_match.group(1)
                full_name = f"{prefix}.{name}" if prefix else name
                doc = " ".join(current_comment)
                current_comment = []
                brace_start = i + enum_match.end() - 1
                depth = 1
                j = brace_start + 1
                while j < n and depth > 0:
                    if text[j] == "{":
                        depth += 1
                    elif text[j] == "}":
                        depth -= 1
                    j += 1
                self.enums[full_name] = {"name": name, "full_name": full_name, "doc": doc}
                self.enums.setdefault(name, self.enums[full_name])
                i = j
                continue

            current_comment = []
            semicolon = text.find(";", i)
            i = semicolon + 1 if semicolon != -1 else i + 1

    # Choose the message that represents the subject, preferring one matching the topic name.
    def root_record(self, default_name: str = "") -> SchemaRecord | None:
        if not self.messages:
            return None

        candidates = list(self.messages.values())
        top_level = [m for m in candidates if "." not in m["full_name"]]
        top_level = top_level or candidates

        chosen = top_level[0]
        if default_name:
            target = default_name.lower().removesuffix("-value").removesuffix("-key").replace("-", "").replace("_", "")
            for m in top_level:
                cand = m["name"].lower().replace("-", "").replace("_", "")
                if cand == target:
                    chosen = m
                    break
        return self.record(chosen)

    # Parse one message into a record, guarding against recursive message types.
    def record(self, msg_info: dict) -> SchemaRecord:
        name = msg_info["name"]
        full_name = msg_info["full_name"]
        self.expanding.append(full_name)
        fields = self._parse_fields(msg_info["body"])
        self.expanding.pop()
        return SchemaRecord(name, msg_info.get("doc", ""), self.namespace, fields)

    # Read a message body's field lines, with their comments, into neutral SchemaFields.
    def _parse_fields(self, body: str) -> list[SchemaField]:
        fields: list[SchemaField] = []
        clean_body = self._strip_nested_blocks(body)

        current_comment: list[str] = []
        for line in clean_body.splitlines():
            line_str = line.strip()
            if not line_str:
                continue
            if line_str.startswith("//"):
                c = line_str.removeprefix("//").strip()
                if c:
                    current_comment.append(c)
                continue
            if line_str.startswith("/*") and line_str.endswith("*/"):
                c = line_str[2:-2].strip()
                if c:
                    current_comment.append(c)
                continue

            inline_doc = ""
            if "//" in line_str:
                line_code, inline_comment = line_str.split("//", 1)
                inline_doc = inline_comment.strip()
                line_str = line_code.strip()

            doc = inline_doc or " ".join(current_comment)
            current_comment = []

            if line_str.startswith(("reserved", "option", "syntax", "package", "import")):
                continue

            m_map = re.match(
                r"^map\s*<\s*([A-Za-z0-9_.]+)\s*,\s*([A-Za-z0-9_.]+)\s*>\s+([A-Za-z0-9_]+)\s*=\s*\d+", line_str
            )
            if m_map:
                key_t, val_t, fname = m_map.group(1), m_map.group(2), m_map.group(3)
                inner = self._type(val_t)
                wrapped = _wrap("map", inner)
                fields.append(SchemaField(fname, f"map<{key_t}, {val_t}>", wrapped.flink_type, True, doc,
                                          wrapped.logical_type, wrapped.nested, "map"))
                continue

            m_field = re.match(
                r"^(?:(repeated|optional|required)\s+)?([A-Za-z0-9_.]+)\s+([A-Za-z0-9_]+)\s*=\s*\d+", line_str
            )
            if m_field:
                modifier, type_name, fname = m_field.group(1), m_field.group(2), m_field.group(3)
                t = self._type(type_name)
                nullable = modifier == "optional" or t.nullable or modifier != "required"
                if modifier == "repeated":
                    wrapped = _wrap("array", t)
                    fields.append(SchemaField(fname, wrapped.data_type, wrapped.flink_type, True, doc,
                                              wrapped.logical_type, wrapped.nested, "array"))
                else:
                    fields.append(SchemaField(fname, t.data_type, t.flink_type, nullable, doc,
                                              t.logical_type, t.nested, t.container))
                continue

        return fields

    # Remove nested messages and enums, and flatten oneofs, so only the message's own fields remain.
    def _strip_nested_blocks(self, body: str) -> str:
        out = []
        i = 0
        n = len(body)
        while i < n:
            rest = body[i:]
            m = re.match(r"^\s*(?:message|enum)\s+[A-Za-z0-9_]+\s*\{", rest)
            if m:
                brace_start = i + m.end() - 1
                depth = 1
                j = brace_start + 1
                while j < n and depth > 0:
                    if body[j] == "{":
                        depth += 1
                    elif body[j] == "}":
                        depth -= 1
                    j += 1
                i = j
                continue

            m_oneof = re.match(r"^\s*oneof\s+[A-Za-z0-9_]+\s*\{", rest)
            if m_oneof:
                brace_start = i + m_oneof.end() - 1
                depth = 1
                j = brace_start + 1
                while j < n and depth > 0:
                    if body[j] == "{":
                        depth += 1
                    elif body[j] == "}":
                        depth -= 1
                    j += 1
                oneof_body = body[brace_start + 1:j - 1]
                out.append(oneof_body)
                i = j
                continue

            out.append(body[i])
            i += 1
        return "".join(out)

    # Resolve a proto type name to primitive, well-known, enum or message and its Flink type.
    def _type(self, type_name: str) -> _Type:
        clean_name = type_name.lstrip(".")
        simple_name = clean_name.rsplit(".", 1)[-1]

        if clean_name in _PROTO_PRIMITIVES:
            return _Type(clean_name, _PROTO_PRIMITIVES[clean_name])
        if simple_name in _PROTO_PRIMITIVES:
            return _Type(simple_name, _PROTO_PRIMITIVES[simple_name])

        if clean_name in _PROTO_WELL_KNOWN:
            flink_t, logical = _PROTO_WELL_KNOWN[clean_name]
            return _Type(clean_name, flink_t, logical_type=logical)
        if simple_name in _PROTO_WELL_KNOWN:
            flink_t, logical = _PROTO_WELL_KNOWN[simple_name]
            return _Type(simple_name, flink_t, logical_type=logical)

        if clean_name in self.enums or simple_name in self.enums:
            return _Type(f"enum:{simple_name}", "STRING")

        msg = self.messages.get(clean_name) or self.messages.get(simple_name)
        if msg is not None:
            if msg["full_name"] in self.expanding:
                return _Type(f"record:{simple_name}")
            rec = self.record(msg)
            return _Type(f"record:{rec.name}", _row(rec), nested=rec, nullable=True)

        return _Type(clean_name)
