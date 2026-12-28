"""Extract entities, joins, lineage and streaming metadata from Flink SQL scripts.

Reads CREATE TABLE DDL (columns with their types and comments, primary key, watermark, changelog
mode, topic) and the SELECTs of CREATE TABLE/VIEW ... AS and INSERT INTO ... SELECT (joins and
lineage via sql_lineage). Every table seen, defined or only referenced, becomes an EntityType
(`flink:<table>`, case-insensitive) and every DDL column a ValueType (`flink:<table>.<column>`).
OntologyBuilder later merges these with dbt and Schema Registry entities by name.
"""
import logging
import re
from dataclasses import dataclass, field

import sqlglot
from sqlglot import exp
from sqlglot.errors import SqlglotError

import streamhouse_ontology.sqlglot_flink as flink
from streamhouse_ontology.extractors.sql_lineage import (
    DEFAULT_DIALECT,
    SqlParseError,
    analyze_expressions,
    split_statements,
    strip_confluent_clauses,
)
from streamhouse_ontology.ontology.models import Entity, FlinkMetadata, Relationship

log = logging.getLogger(__name__)

CHANGELOG_MODES = ("append", "upsert", "retract")
# Words that start a column constraint, ending its data type.
_CONSTRAINT_WORDS = {"NOT", "NULL", "COMMENT", "PRIMARY", "UNIQUE", "METADATA", "AS", "CONSTRAINT", "GENERATED"}


@dataclass
class _Column:
    name: str
    data_type: str | None  # as written in the DDL; None for computed columns
    description: str = ""


@dataclass
class _Table:
    name: str  # as first seen
    description: str = ""
    columns: list[_Column] = field(default_factory=list)
    defined: bool = False  # a CREATE TABLE with a schema or options has been seen
    qualifier: str = ""  # "catalog.database" as written in the CREATE, when given


class _Script:
    """What one extract() call has collected so far."""

    # Start empty accumulators for tables, edges and metadata gathered across a script's statements.
    def __init__(self) -> None:
        self.tables: dict[str, _Table] = {}  # keyed by lower-cased name, in first-seen order
        self.relationships: dict[str, Relationship] = {}  # keyed by id: repeats collapse, order is stable
        self.metadata: dict[str, FlinkMetadata] = {}

    # Create a table on first sight, so referenced-only tables still become entities with a stable id.
    def table_id(self, name: str) -> str:
        """Register a table by name (if new) and return its entity id."""
        self.tables.setdefault(name.lower(), _Table(name))
        return f"flink:{name.lower()}"

    # Fetch the table record by case-insensitive name for later updates by DDL handling.
    def table(self, name: str) -> _Table:
        return self.tables[name.lower()]

    # Record an edge once by id so repeated statements do not duplicate relationships.
    def add(self, rel: Relationship) -> None:
        self.relationships.setdefault(rel.id, rel)

    # Convert the collected tables and edges into the entities, relationships and metadata callers need.
    def build(self) -> tuple[list[Entity], list[Relationship], dict[str, FlinkMetadata]]:
        entities: list[Entity] = []
        has_field: list[Relationship] = []
        for key, table in self.tables.items():
            table_id = f"flink:{key}"
            table_iri = f"flink:{table.qualifier}.{key}" if table.qualifier else table_id
            entities.append(Entity(id=table_id, name=table.name, type="EntityType",
                                   description=table.description, source="flink", iri=table_iri))
            for col in table.columns:
                col_id = f"{table_id}.{col.name}"
                entities.append(Entity(id=col_id, name=col.name, type="ValueType",
                                       description=col.description, source="flink",
                                       iri=f"{table_iri}.{col.name}"))
                has_field.append(Relationship(
                    id=f"{table_id}->{col.name}", source_entity_id=table_id, target_entity_id=col_id,
                    type="has_field",
                    metadata={"data_type": col.data_type, "flink_type": col.data_type}))
        return entities, has_field + list(self.relationships.values()), self.metadata


class FlinkSqlExtractor:
    # Entry point that turns a Flink SQL script into ontology entities, lineage edges and metadata.
    def extract(self, sql_text: str) -> tuple[list[Entity], list[Relationship], dict[str, FlinkMetadata]]:
        """Return (entities, relationships, flink_metadata keyed by table entity id) for a script.

        Statements that fail to parse are skipped with a warning; non DDL/DML statements are ignored.
        """
        script = _Script()
        for text in split_statements(sql_text):
            statement, text = self._parse(text)
            if isinstance(statement, exp.Create):
                self._create(statement, text, script)
            elif isinstance(statement, exp.Insert):
                self._select(self._table(statement.this), statement.expression, script)
        return script.build()

    # Parse one statement leniently so one unsupported statement never aborts the whole script.
    def _parse(self, text: str) -> tuple[exp.Expression | None, str]:
        """Parse one statement; (None, text) with a warning when it looked like DDL/DML but cannot be.

        Returns the text actually parsed, because node source offsets refer to it.
        """
        text = strip_confluent_clauses(text)
        try:
            statement = sqlglot.parse_one(text, read=DEFAULT_DIALECT)
        except SqlglotError as exc:
            log.warning("skipping statement that cannot be parsed (%s): %.80s", str(exc).splitlines()[0], text)
            return None, text
        if isinstance(statement, exp.Command):
            if re.match(r"\s*(CREATE|INSERT)\b", text, re.IGNORECASE):
                log.warning("skipping statement with unsupported syntax: %.80s", text)
            return None, text
        return statement, text

    # Capture a CREATE's table definition and the lineage of its AS SELECT.
    def _create(self, create: exp.Create, text: str, script: _Script) -> None:
        schema = create.this if isinstance(create.this, exp.Schema) else None
        name = self._table(schema.this if schema else create.this)
        if name is None:
            return
        table_id = script.table_id(name)
        table = script.table(name)
        target = schema.this if schema else create.this
        qualifier = ".".join(part for part in (target.catalog, target.db) if part)
        if qualifier:
            table.qualifier = qualifier
        properties = create.args.get("properties")
        if create.kind == "TABLE" and (schema is not None or properties):
            if table.defined:
                log.warning("table %s is defined more than once; keeping the last definition", name)
            table.defined = True
            table.description = self._comment(properties)
            table.columns = self._columns(schema, text)
            script.metadata[table_id] = self._metadata(table_id, name, schema, properties)
        if create.expression is not None:
            self._select(name, create.expression, script)

    # --- DDL -> columns and FlinkMetadata -------------------------------------------------

    # Use the table COMMENT as the entity description.
    @staticmethod
    def _comment(properties: exp.Properties | None) -> str:
        for prop in properties.expressions if properties else []:
            if isinstance(prop, exp.SchemaCommentProperty):
                return prop.this.name
        return ""

    # Collect column names, comments and the original type text for the has_field edges.
    def _columns(self, schema: exp.Schema | None, text: str) -> list[_Column]:
        columns = []
        for node in schema.expressions if schema else []:
            if not isinstance(node, exp.ColumnDef):
                continue
            comment = ""
            for constraint in node.args.get("constraints", []):
                if isinstance(constraint.args.get("kind"), exp.CommentColumnConstraint):
                    comment = constraint.args["kind"].this.name
            end = node.this.meta.get("end")
            data_type = _column_type(text, end + 1) if end is not None else None
            columns.append(_Column(node.name, data_type, comment))
        return columns

    # Gather key, watermark, changelog mode and topic into the FlinkMetadata of a table.
    def _metadata(self, table_id: str, table: str, schema: exp.Schema | None,
                  properties: exp.Properties | None) -> FlinkMetadata:
        options = self._options(properties)
        event_time, strategy = None, None
        for node in schema.find_all(flink.Watermark) if schema else []:
            event_time = node.args["column"].name
            strategy = node.args["expression"].sql(dialect=DEFAULT_DIALECT)
        return FlinkMetadata(
            entity_id=table_id,
            primary_key=self._primary_key(schema),
            event_time_column=event_time,
            watermark_strategy=strategy,
            changelog_mode=self._changelog_mode(table, options),
            topic_name=self._topic(table, options),
        )

    # Flatten the WITH options so connector settings can be looked up by key.
    @staticmethod
    def _options(properties: exp.Properties | None) -> dict[str, str]:
        """The WITH ('key' = 'value', ...) options as a dict."""
        options = {}
        for prop in properties.expressions if properties else []:
            if isinstance(prop, exp.Property) and isinstance(prop.this, exp.Literal) and prop.args.get("value"):
                options[prop.this.name] = prop.args["value"].name
        return options

    # Find the key columns, whether declared at table level or inline on a column.
    @staticmethod
    def _primary_key(schema: exp.Schema | None) -> list[str]:
        """Table-level PRIMARY KEY (a, b) columns, else the column carrying an inline PRIMARY KEY."""
        if schema is None:
            return []
        for node in schema.expressions:
            if isinstance(node, exp.PrimaryKey):
                return [e.name for e in node.expressions]
        return [
            col.name
            for col in schema.expressions
            if isinstance(col, exp.ColumnDef)
            and any(isinstance(c.args.get("kind"), exp.PrimaryKeyColumnConstraint) for c in col.args.get("constraints", []))
        ]

    # Resolve how a table's changes are encoded, defaulting from the connector when unset.
    @staticmethod
    def _changelog_mode(table: str, options: dict[str, str]) -> str:
        mode = options.get("changelog.mode")
        if mode is None:
            return "upsert" if options.get("connector") == "upsert-kafka" else "append"
        if mode.lower() not in CHANGELOG_MODES:
            log.warning("table %s has unknown changelog.mode %r; assuming append", table, mode)
            return "append"
        return mode.lower()

    # Resolve the Kafka topic behind a table so it can be linked to schema registry subjects.
    @staticmethod
    def _topic(table: str, options: dict[str, str]) -> str | None:
        """The 'topic' option; on Confluent Cloud (or with no connector) the topic is the table name."""
        if "topic" in options:
            return options["topic"]
        return table if options.get("connector", "confluent") == "confluent" else None

    # --- SELECT -> joins and lineage ------------------------------------------------------

    # Record lineage and joins from the SELECT that feeds a sink table.
    def _select(self, sink: str | None, select: exp.Expression, script: _Script) -> None:
        """Add `references` (sink -> each upstream table) and `joins_to` edges for a sink's SELECT."""
        if sink is None or select is None:
            return
        sink_id = script.table_id(sink)
        try:
            analysis = analyze_expressions([select])
        except SqlParseError as exc:
            log.warning("skipping lineage of %s: %s", sink, exc)
            return
        for upstream in analysis.tables:
            upstream_id = script.table_id(upstream)
            if upstream_id != sink_id:
                script.add(Relationship(id=f"flink:ref:{sink_id}->{upstream_id}", source_entity_id=sink_id,
                                        target_entity_id=upstream_id, type="references"))
        for join in analysis.joins:
            left, right = script.table_id(join.left_table), script.table_id(join.right_table)
            if left != right:
                script.add(Relationship(
                    id=f"flink:join:{sink_id}:{left}->{right}", source_entity_id=left, target_entity_id=right,
                    type="joins_to",
                    metadata={"statement": sink, "join_type": join.kind,
                              "keys": [list(p) for p in join.key_pairs], "temporal": join.temporal},
                ))

    # Extract a plain table name from CREATE/INSERT targets, which sqlglot may wrap in a Schema.
    @staticmethod
    def _table(node: exp.Expression | None) -> str | None:
        """Table name (last part) of a CREATE/INSERT target, which may be wrapped in a column-list Schema."""
        if isinstance(node, exp.Schema):
            node = node.this
        return node.name if isinstance(node, exp.Table) and node.name else None


# Keep the column type exactly as written, since sqlglot's rendering loses Flink precision and ROW types.
def _column_type(text: str, pos: int) -> str | None:
    """The data type as written, scanning from just after a column name.

    The type ends at the first top-level constraint keyword (NOT NULL, COMMENT, ...), comma or the
    schema's closing parenthesis. sqlglot's own rendering is lossy for Flink types (TIMESTAMP(3) loses
    its precision, ROW<...> becomes STRUCT<...>), so the original text is kept, whitespace collapsed.
    """
    depth, i = 0, pos
    while i < len(text):
        ch = text[i]
        if ch in "'`\"":
            i = text.find(ch, i + 1)
            if i == -1:
                return None
        elif ch in "(<":
            depth += 1
        elif ch in ")>":
            if depth == 0:
                break
            depth -= 1
        elif ch == "," and depth == 0:
            break
        elif depth == 0 and (ch.isalpha() or ch == "_") and not (text[i - 1].isalnum() or text[i - 1] == "_"):
            word = re.match(r"\w+", text[i:]).group()
            if word.upper() in _CONSTRAINT_WORDS:
                break
            i += len(word)
            continue
        i += 1
    raw = " ".join(text[pos:i].split())
    raw = re.sub(r"([<(])\s+|\s+([>)])", lambda m: m.group(1) or m.group(2), raw)
    return raw or None
