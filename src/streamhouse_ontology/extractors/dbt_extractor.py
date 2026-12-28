"""Extract entities and relationships from a dbt project.

YAML `models:` and `sources:` give entities and has_field edges; the models' .sql files give
lineage (`references`, model -> upstream) and `joins_to` edges via sql_lineage.
"""
import json
import logging
import re
from pathlib import Path

import yaml

from streamhouse_ontology.extractors.base import ExtractorBase
from streamhouse_ontology.extractors.sql_lineage import SqlParseError, analyze_sql
from streamhouse_ontology.ontology.models import Entity, FlinkMetadata, Relationship

log = logging.getLogger(__name__)

DEFAULT_MODEL_PATHS = ["models"]

_QUOTED = r"""['"]([^'"]+)['"]"""
_REF = re.compile(r"\{\{\s*ref\(\s*(?:" + _QUOTED + r"\s*,\s*)?" + _QUOTED + r"\s*\)\s*\}\}")
_SOURCE = re.compile(r"\{\{\s*source\(\s*" + _QUOTED + r"\s*,\s*" + _QUOTED + r"\s*\)\s*\}\}")
_CONFIG_START = re.compile(r"\{\{\s*config\(")
_CHANGELOG_MODE = re.compile(r"""['"]changelog\.mode['"]\s*:\s*['"](\w+)['"]""")
_WATERMARK = re.compile(r"^\s*WATERMARK\s+FOR\s+(\S+)\s+AS\s+(.+?)\s*;?\s*$", re.IGNORECASE | re.DOTALL)
_JINJA_COMMENT_OR_TAG = re.compile(r"\{#.*?#\}|\{%.*?%\}", re.DOTALL)
_JINJA_EXPR = re.compile(r"\{\{.*?\}\}", re.DOTALL)
# `description: value` where the value starts with neither a quote, a block indicator (| >), a flow/anchor/tag char
_PLAIN_DESCRIPTION = re.compile(r"""^(\s*(?:-\s+)?description:\s+)([^\s'"|>\[{&*!%@`#].*)$""")


class DbtExtractor(ExtractorBase):
    """Reads a dbt project. Models and source tables are EntityTypes, their columns ValueTypes.

    Missing descriptions, malformed YAML and unparseable SQL never abort extraction: the
    entity is kept with an empty description (so it can still be embedded by name) or the
    file/entry is skipped, and a warning is logged.
    """

    # Pin the project root and IRI base so every dbt entity gets a stable id and IRI.
    def __init__(self, dbt_project_path: str):
        self.root = Path(dbt_project_path)
        self._docs: dict[Path, object] = {}
        self._iri_base = f"dbt:{self._project_name()}"

    # Turn a dbt project's YAML and SQL into entities, has_field, references and joins_to edges.
    def extract(self) -> tuple[list[Entity], list[Relationship]]:
        entities: list[Entity] = []
        relationships: list[Relationship] = []
        seen: set[str] = set()
        model_paths = self._model_paths()

        for yml in self._files(model_paths, ("*.yml", "*.yaml")):
            for model in self._entries(yml, "models"):
                self._add_table(model, f"dbt:{model.get('name')}" if isinstance(model, dict) else "",
                                "model", yml, entities, relationships, seen)
            for source in self._entries(yml, "sources"):
                self._add_source(source, yml, entities, relationships, seen)

        sql_files = {p.stem: p for p in self._files(model_paths, ("*.sql",))}
        for name, sql_file in sql_files.items():
            if f"dbt:{name}" not in seen:
                log.warning("model %s (%s) has no YAML entry; adding it without description", name, sql_file)
                entities.append(Entity(id=f"dbt:{name}", name=name, type="EntityType", description="", source="dbt",
                                       iri=f"{self._iri_base}/{name}"))
                seen.add(f"dbt:{name}")

        resolver = _Resolver(entities)
        for name, sql_file in sql_files.items():
            relationships.extend(self._sql_relationships(name, sql_file, resolver))
        log.info("dbt project %s: %d entities, %d relationships from %d SQL models (model paths %s)",
                 self.root, len(entities), len(relationships), len(sql_files), model_paths)
        return entities, relationships

    # Surface streaming semantics (topic, key, watermark, changelog) that the ontology keeps per table.
    def extract_metadata(self) -> dict[str, FlinkMetadata]:
        """Streaming semantics declared in the project, keyed by entity id, one entry per model and source table.

        - topic: dbt makes the Kafka topic the model's name (its file name); a source table's is its
          `identifier`, else its name.
        - primary key: `primary_key` constraints on the model's columns, or a model-level `primary_key`
          constraint with `columns`.
        - changelog mode: the `changelog.mode` of the `with` option of config() in the model's SQL.
        - watermark: a model-level `type: custom` constraint `WATERMARK FOR col AS expr` in the YAML.
        What is not declared keeps the FlinkMetadata default (append, no event time).
        """
        model_paths = self._model_paths()
        declared: dict[str, dict] = {}  # model name -> primary key, watermark found in its YAML
        metadata: dict[str, FlinkMetadata] = {}
        for yml in self._files(model_paths, ("*.yml", "*.yaml")):
            for model in self._entries(yml, "models"):
                name = model.get("name") if isinstance(model, dict) else None
                if isinstance(name, str) and name:
                    declared.setdefault(name, {"primary_key": self._primary_key(model), "watermark": self._watermark(model)})
            for source in self._entries(yml, "sources"):
                for table in (source.get("tables") if isinstance(source, dict) else None) or []:
                    name = table.get("name") if isinstance(table, dict) else None
                    if isinstance(name, str) and name and isinstance(source.get("name"), str):
                        entity_id = f"dbt:source:{source['name']}.{name}"
                        identifier = table.get("identifier")
                        physical = identifier if isinstance(identifier, str) and identifier else None
                        metadata[entity_id] = FlinkMetadata(
                            entity_id=entity_id, primary_key=[], topic_name=physical or name,
                            table_name=physical if physical != name else None)
        modes = {p.stem: _config_changelog_mode(p.read_text()) for p in self._files(model_paths, ("*.sql",))}
        for name in sorted(set(declared) | set(modes)):
            found = declared.get(name, {})
            event_time, strategy = found.get("watermark") or (None, None)
            metadata[f"dbt:{name}"] = FlinkMetadata(
                entity_id=f"dbt:{name}", primary_key=found.get("primary_key") or [], event_time_column=event_time,
                watermark_strategy=strategy, changelog_mode=modes.get(name) or "append", topic_name=name)
        return metadata

    # Find the declared key so downstream Flink metadata knows how rows are identified.
    @staticmethod
    def _primary_key(model: dict) -> list[str]:
        """Primary key columns from a model-level `primary_key` constraint, else from the columns' own."""
        constraints = model.get("constraints")
        for constraint in constraints if isinstance(constraints, list) else []:
            columns = constraint.get("columns") if isinstance(constraint, dict) and constraint.get("type") == "primary_key" else None
            if isinstance(columns, list) and columns:
                return [str(c) for c in columns]
        key = []
        columns = model.get("columns")
        for column in columns if isinstance(columns, list) else []:
            if not isinstance(column, dict) or not isinstance(column.get("name"), str):
                continue
            declared = column.get("constraints")
            if any(isinstance(c, dict) and c.get("type") == "primary_key" for c in (declared if isinstance(declared, list) else [])):
                key.append(column["name"])
        return key

    # Recover the event-time column and strategy that dbt can only express as a custom constraint.
    @staticmethod
    def _watermark(model: dict) -> tuple[str, str] | None:
        """(event time column, strategy) from the model's `WATERMARK FOR ... AS ...` custom constraint."""
        constraints = model.get("constraints")
        for constraint in constraints if isinstance(constraints, list) else []:
            expression = constraint.get("expression") if isinstance(constraint, dict) else None
            match = _WATERMARK.match(expression) if constraint.get("type") == "custom" and isinstance(expression, str) else None
            if match:
                return match.group(1).strip("`\"'"), match.group(2)
        return None

    # --- project layout -------------------------------------------------------------------

    # Name the IRI namespace after the dbt project so entities from different projects do not collide.
    def _project_name(self) -> str:
        """`name` from dbt_project.yml, falling back to the directory name."""
        project_file = self.root / "dbt_project.yml"
        try:
            project = yaml.safe_load(project_file.read_text()) or {}
        except (OSError, yaml.YAMLError):
            project = {}
        name = project.get("name") if isinstance(project, dict) else None
        return name if isinstance(name, str) and name else self.root.name

    # Locate where models live, failing early when the directory is not a dbt project.
    def _model_paths(self) -> list[str]:
        """Model directories from dbt_project.yml (`model-paths`, default ["models"])."""
        project_file = self.root / "dbt_project.yml"
        if not project_file.is_file():
            raise FileNotFoundError(f"no dbt_project.yml in {self.root}")
        project = yaml.safe_load(project_file.read_text()) or {}
        paths = project.get("model-paths", DEFAULT_MODEL_PATHS) if isinstance(project, dict) else None
        return paths if isinstance(paths, list) else DEFAULT_MODEL_PATHS

    # List model files deterministically so repeated runs produce identical ontologies.
    def _files(self, model_paths: list[str], patterns: tuple[str, ...]) -> list[Path]:
        """Files matching the patterns under the model paths, sorted for deterministic output."""
        found = {p for rel in model_paths for pat in patterns for p in (self.root / rel).rglob(pat)}
        return sorted(found)

    # Parse each YAML once and tolerate common dbt description quirks instead of aborting extraction.
    def _load(self, path: Path):
        """The parsed YAML document of a file, or None when unparseable; each file is read and warned about once.

        Strict YAML is tried first. If it fails, unquoted `description:` values holding ": " are quoted and the
        parse is retried, since such descriptions are common in dbt projects."""
        if path not in self._docs:
            text = path.read_text()
            try:
                doc = yaml.safe_load(text)
            except yaml.YAMLError as exc:
                try:
                    doc = yaml.safe_load(_quote_plain_descriptions(text))
                    log.info("%s: read after quoting descriptions that hold ': '", path)
                except yaml.YAMLError:
                    log.warning("skipping %s: invalid YAML (%s)", path, exc)
                    doc = None
            self._docs[path] = doc
        return self._docs[path]

    # Give callers a safe list of models or sources even when a file is empty or invalid.
    def _entries(self, path: Path, key: str) -> list:
        """The list under `key` in one YAML file, or [] when absent or the file is unparseable."""
        doc = self._load(path)
        entries = doc.get(key) if isinstance(doc, dict) else None
        return entries if isinstance(entries, list) else []

    # --- YAML -> entities -----------------------------------------------------------------

    # Register each declared source table as an entity so models that read it can link to it.
    def _add_source(self, source, yml: Path, entities, relationships, seen: set[str]) -> None:
        source_name = source.get("name") if isinstance(source, dict) else None
        if not isinstance(source_name, str) or not source_name:
            log.warning("skipping source entry without a name in %s", yml)
            return
        tables = source.get("tables")
        for table in tables if isinstance(tables, list) else []:
            table_name = table.get("name") if isinstance(table, dict) else None
            if isinstance(table_name, str) and table_name:
                schema = source.get("schema")
                self._add_table(table, f"dbt:source:{source_name}.{table_name}",
                                f"source table {source_name}", yml, entities, relationships, seen,
                                iri_path=f"{schema if isinstance(schema, str) and schema else source_name}.{table_name}")
            else:
                log.warning("skipping table entry without a name in source %s (%s)", source_name, yml)

    # Emit one table entity and its column entities, skipping unnamed or duplicate entries with a warning.
    def _add_table(self, node, node_id: str, label: str, yml: Path, entities, relationships,
                   seen: set[str], iri_path: str | None = None) -> None:
        """Add one model or source table (an EntityType) and its columns (ValueTypes)."""
        name = node.get("name") if isinstance(node, dict) else None
        if not isinstance(name, str) or not name:
            log.warning("skipping %s entry without a name in %s", label.split()[0], yml)
            return
        if node_id in seen:
            log.warning("%s %s defined more than once (again in %s); keeping the first", label, name, yml)
            return
        seen.add(node_id)

        description = self._description(node)
        if not description:
            log.warning("%s %s has no description", label, name)
        table_iri = f"{self._iri_base}/{iri_path or name}"
        entities.append(Entity(id=node_id, name=name, type="EntityType", description=description, source="dbt",
                               iri=table_iri))

        columns = node.get("columns")
        key_columns = set(self._primary_key(node))
        for column in columns if isinstance(columns, list) else []:
            col_name = column.get("name") if isinstance(column, dict) else None
            if not isinstance(col_name, str) or not col_name:
                log.warning("skipping column entry without a name in %s %s (%s)", label, name, yml)
                continue
            col_id = f"{node_id}.{col_name}"
            col_description = self._description(column)
            if not col_description:
                log.warning("column %s.%s has no description", name, col_name)
            entities.append(
                Entity(id=col_id, name=col_name, type="ValueType", description=col_description, source="dbt",
                       iri=f"{table_iri}.{col_name}")
            )
            relationships.append(
                Relationship(id=f"{node_id}->{col_name}", source_entity_id=node_id,
                             target_entity_id=col_id, type="has_field",
                             metadata=self._column_type(column, col_name in key_columns))
            )

    # Read the declared column type and nullability; a column with no `data_type` gets no metadata.
    @staticmethod
    def _column_type(column: dict, is_key: bool) -> dict:
        """`data_type` is the Flink type; a not_null or primary_key constraint makes the column non-nullable."""
        data_type = column.get("data_type")
        if not isinstance(data_type, str) or not data_type.strip():
            return {}
        declared = column.get("constraints")
        not_null = is_key or any(isinstance(c, dict) and c.get("type") in ("not_null", "primary_key")
                                 for c in (declared if isinstance(declared, list) else []))
        return {"data_type": data_type.strip(), "flink_type": data_type.strip(), "nullable": not not_null}

    # Normalise optional YAML descriptions so entities can still be embedded by name when empty.
    @staticmethod
    def _description(node: dict) -> str:
        value = node.get("description")
        return value.strip() if isinstance(value, str) else ""

    # --- SQL -> lineage and joins ---------------------------------------------------------

    # Derive lineage and join edges from a model's SQL, which the YAML does not describe.
    def _sql_relationships(self, model: str, sql_file: Path, resolver: "_Resolver") -> list[Relationship]:
        """`references` edges to every upstream table and `joins_to` edges for equi-joins of one model."""
        try:
            analysis = analyze_sql(_render_jinja(sql_file.read_text()))
        except SqlParseError as exc:
            log.warning("skipping lineage of %s: cannot parse %s (%s)", model, sql_file, exc)
            return []

        model_id = f"dbt:{model}"
        relationships: dict[str, Relationship] = {}  # keyed by id: repeated joins of a pair collapse
        for table in analysis.tables:
            upstream = resolver.resolve(table, model)
            if upstream and upstream != model_id:
                rel = Relationship(id=f"ref:{model_id}->{upstream}", source_entity_id=model_id,
                                   target_entity_id=upstream, type="references")
                relationships.setdefault(rel.id, rel)
        for join in analysis.joins:
            left, right = resolver.resolve(join.left_table, model), resolver.resolve(join.right_table, model)
            if left and right and left != right:
                rel = Relationship(
                    id=f"join:{model_id}:{left}->{right}", source_entity_id=left, target_entity_id=right,
                    type="joins_to",
                    metadata={"model": model, "join_type": join.kind, "keys": [list(p) for p in join.key_pairs]},
                )
                relationships.setdefault(rel.id, rel)
        return list(relationships.values())


# Rescue YAML files whose unquoted descriptions contain ': ' so their entities are not lost.
def _quote_plain_descriptions(text: str) -> str:
    """Double-quote every plain (unquoted, not `|`/`>`) `description:` value, joining its continuation lines.

    A plain YAML scalar may not hold ": ", which descriptions such as "Cohort: Gen Z, Gen X" do. A continuation
    line is a non-blank line indented deeper than the key."""
    lines, out, i = text.split("\n"), [], 0
    while i < len(lines):
        match = _PLAIN_DESCRIPTION.match(lines[i])
        if not match:
            out.append(lines[i])
            i += 1
            continue
        prefix, value = match.group(1), match.group(2).strip()
        indent = len(prefix) - len(prefix.lstrip(" -"))
        i += 1
        while i < len(lines) and lines[i].strip() and len(lines[i]) - len(lines[i].lstrip(" ")) > indent:
            value += " " + lines[i].strip()
            i += 1
        out.append(f"{prefix}{json.dumps(value)}")
    return "\n".join(out)


# Locate a config() block precisely so it can be removed or read despite nested parentheses and quotes.
def _config_span(sql: str, begin: int = 0) -> tuple[int, int, int] | None:
    """(start of `{{ config(`, start of its arguments, end of `) }}`) for the first config block, or None.

    The closing parenthesis is found by counting, outside quoted strings, because the arguments may hold
    strings with their own `{{ ... }}` and parentheses (pre_hook)."""
    start = _CONFIG_START.search(sql, begin)
    if not start:
        return None
    depth, quote, i = 1, None, start.end()
    while i < len(sql) and depth:
        ch = sql[i]
        if quote:
            quote = None if ch == quote and sql[i - 1] != "\\" else quote
        elif ch in "'\"":
            quote = ch
        elif ch == "(":
            depth += 1
        elif ch == ")":
            depth -= 1
        i += 1
    end = re.compile(r"\s*\}\}").match(sql, i)
    return start.start(), start.end(), end.end() if end else i


# Drop dbt config() blocks so the remaining SQL can be parsed for lineage.
def _strip_config(sql: str) -> str:
    """Remove `{{ config(...) }}` blocks."""
    while (span := _config_span(sql)):
        sql = sql[:span[0]] + sql[span[2]:]
    return sql


# Read the changelog mode a model declares in config() for the Flink metadata.
def _config_changelog_mode(sql: str) -> str | None:
    """The `changelog.mode` set in the `with` option of the model's config(), lower-cased, or None."""
    span = _config_span(sql)
    match = _CHANGELOG_MODE.search(sql[span[1]:span[2]]) if span else None
    return match.group(1).lower() if match else None


# Turn dbt Jinja into plain SQL with ref/source placeholders so sqlglot can extract lineage.
def _render_jinja(sql: str) -> str:
    """Make dbt SQL parseable: ref()/source() become quoted placeholders, other Jinja is dropped.

    Placeholders are `"ref:<model>"` and `"source:<source>.<table>"`; control blocks are removed
    (keeping both branches) and leftover expressions become NULL.
    """
    sql = _strip_config(sql)
    sql = _REF.sub(lambda m: f'"ref:{m.group(2)}"', sql)
    sql = _SOURCE.sub(lambda m: f'"source:{m.group(1)}.{m.group(2)}"', sql)
    sql = _JINJA_COMMENT_OR_TAG.sub("", sql)
    return _JINJA_EXPR.sub("null", sql)


class _Resolver:
    """Maps table names found in SQL (placeholders or bare names) to entity ids."""

    # Index known entities by id and lower-cased name so SQL table names can be mapped to them.
    def __init__(self, entities: list[Entity]):
        self.ids = {e.id for e in entities if e.type == "EntityType"}
        self.by_name: dict[str, str] = {}
        # models first so a bare name prefers a model over a source of the same name
        for e in sorted((e for e in entities if e.type == "EntityType"), key=lambda e: e.id.startswith("dbt:source:")):
            self.by_name.setdefault(e.name.lower(), e.id)

    # Map a table name or ref/source placeholder from SQL to an entity id, warning on unknown targets.
    def resolve(self, table: str, model: str) -> str | None:
        if table.startswith("ref:"):
            entity_id = f"dbt:{table[4:]}"
        elif table.startswith("source:"):
            entity_id = f"dbt:source:{table[7:]}"
        else:
            return self.by_name.get(table.lower())
        if entity_id in self.ids:
            return entity_id
        log.warning("model %s references %s which is not a known model or source", model, table.split(":", 1)[1])
        return None
