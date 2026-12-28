"""Tools an LLM agent calls to write correct Flink SQL: look up concepts, find join paths, search, get DDL, validate.

Every tool returns plain JSON-serializable dicts and lists, and each docstring is written to be shown to
the agent as the tool description. Tools never raise on unknown names: they answer `found: False` with
close suggestions, so the agent can correct itself.
"""
import difflib
from collections.abc import Callable
from dataclasses import replace

from streamhouse_ontology.agent.validator import validate_flink_sql as _validate
from streamhouse_ontology.embedding.pipeline import EmbeddingPipeline
from streamhouse_ontology.ontology.graph import shortest_path
from streamhouse_ontology.ontology.layers import base_name, layer_of, layer_rank, physical_name
from streamhouse_ontology.ontology.models import ROWTIME, Entity, FlinkMetadata, Relationship
from streamhouse_ontology.storage.queries import StorageLayer

_JOIN_KEYWORDS = {"inner": "JOIN", "left": "LEFT JOIN", "right": "RIGHT JOIN", "full": "FULL OUTER JOIN"}
_SWAPPED_SIDES = {"left": "right", "right": "left"}
# Added to the cosine similarity when ranking search hits, so that among nearly equal matches the curated table wins.
_LAYER_BOOST = {"gold": 0.06, "silver": 0.03, None: 0.02, "bronze": 0.0}


# Backtick-quote SQL identifiers safely so generated Flink DDL and FROM clauses handle reserved names.
def _quote(name: str) -> str:
    return "`" + name.replace("`", "``") + "`"


# Normalize and single-quote text for Flink SQL COMMENT clauses in generated DDL.
def _comment(text: str) -> str:
    return "'" + " ".join(text.split()).replace("'", "''") + "'"


class AgentTools:
    """The ontology as an agent sees it.

    `embedding` enables search_semantic; `explain(sql) -> list[str]` enables cluster validation in
    validate_flink_sql (without it validation is offline only).
    """

    # Wire storage, optional semantic search, and optional cluster explain hooks for agent tool calls.
    def __init__(self, store: StorageLayer, embedding: EmbeddingPipeline | None = None,
                 explain: Callable[[str], list[str]] | None = None):
        self.store = store
        self.embedding = embedding
        self.explain = explain

    # --- concepts -------------------------------------------------------------------------

    # Expose sorted concept names so the agent can discover available tables or columns.
    def list_concepts(self, include_fields: bool = False) -> list[str]:
        """Names of the tables in the ontology (sorted); with include_fields also column names."""
        entities = self.store.query_all_entities(None if include_fields else "EntityType")
        return sorted({e.name for e in entities}, key=lambda n: (n.lower(), n))

    # Give the agent full table or column context for a term, preferring curated layers and offering hints.
    def describe_concept(self, name: str) -> dict:
        """Describe a table (columns with Flink types, primary key, event-time column, watermark, changelog
        mode, topic, joins with other tables, upstream and downstream tables) or, for a column name, list
        the tables that have it. `table_name` is the name to use in SQL. A business term such as
        "transactions" resolves to the most curated table with that meaning (gold: dimensions and facts, over
        silver: staging models, over bronze: raw sources) and says so in `resolved_from`; the exact name of a
        lower-layer table is honoured, with the better table in `preferred`. `temporal_join_safe` is true only
        if the table has an event-time column and a primary key."""
        resolved = self._resolve_table(name)
        if resolved:
            table, siblings = resolved
            return self._describe_table(table, siblings, term=name)
        matches = self.store.query_entities(name)
        if matches:
            return self._describe_column(name, matches)
        return self._not_found(name)

    # Assemble table metadata, columns, joins, lineage, and preferred curated alternatives for the agent.
    def _describe_table(self, table: Entity, siblings: list[Entity], term: str) -> dict:
        relationships = self.store.query_relationships(table.id)
        metadata = self.store.query_all_flink_metadata()
        meta = metadata.get(table.id)
        others = self.store.query_entities_by_ids(
            sorted({i for r in relationships for i in (r.source_entity_id, r.target_entity_id)} - {table.id}))
        columns, joins, upstream, downstream = [], [], set(), set()
        for r in relationships:
            outgoing = r.source_entity_id == table.id
            other = others.get(r.target_entity_id if outgoing else r.source_entity_id)
            if other is None:
                continue
            if r.type == "has_field" and outgoing:
                columns.append({"id": other.id, "name": other.name, "description": other.description,
                                "flink_type": r.metadata.get("flink_type"), "nullable": r.metadata.get("nullable")})
            elif r.type == "joins_to":
                keys = r.metadata.get("keys", [])
                joins.append({"table": physical_name(other, metadata.get(other.id)),
                              "direction": "outgoing" if outgoing else "incoming",
                              "keys": keys if outgoing else [[b, a] for a, b in keys],
                              "join_type": r.metadata.get("join_type"), "temporal": bool(r.metadata.get("temporal"))})
            elif r.type == "references" and other.type == "EntityType":
                (upstream if outgoing else downstream).add(physical_name(other, metadata.get(other.id)))
        result = {
            "found": True, "kind": "table", "id": table.id, "name": table.name,
            "table_name": physical_name(table, meta), "layer": layer_of(table), "source": table.source,
            "description": table.description,
            "primary_key": meta.primary_key if meta else [],
            "event_time_column": meta.event_time_column if meta else None,
            "watermark_strategy": meta.watermark_strategy if meta else None,
            "changelog_mode": meta.changelog_mode if meta else None,
            "topic": meta.topic_name if meta else None,
            "temporal_join_safe": bool(meta and meta.event_time_column and meta.primary_key),
            "columns": columns, "joins": joins,
            "upstream": sorted(upstream), "downstream": sorted(downstream),
        }
        if result["table_name"].lower() != term.strip().lower():
            result["resolved_from"] = term
        same_name = [t.id for t in siblings if t.name.lower() == table.name.lower()]
        if same_name:
            result["other_matches"] = same_name
        different = [t for t in siblings if t.name.lower() != table.name.lower()]
        if different:
            result["also_available"] = [{"table_name": physical_name(t, metadata.get(t.id)), "layer": layer_of(t)}
                                        for t in different]
            best = different[0]
            if layer_rank(layer_of(best)) > layer_rank(result["layer"]):
                result["preferred"] = {
                    "table_name": physical_name(best, metadata.get(best.id)), "layer": layer_of(best),
                    "reason": "a more curated table with the same business meaning; prefer it for business questions"}
        return result

    # Return matching columns with their parent tables and Flink types when a concept is a field name.
    def _describe_column(self, name: str, columns: list[Entity]) -> dict:
        matches = []
        for column in columns:
            parent = self._parent_table(column)
            edge = next((r for r in self.store.query_relationships(column.id)
                         if r.type == "has_field" and r.target_entity_id == column.id), None)
            matches.append({"id": column.id, "table": parent.name if parent else None,
                            "table_id": parent.id if parent else None, "description": column.description,
                            "flink_type": edge.metadata.get("flink_type") if edge else None})
        return {"found": True, "kind": "column", "name": name, "matches": matches}

    # Find the owning table entity for a column via its incoming has_field relationship.
    def _parent_table(self, column: Entity) -> Entity | None:
        for r in self.store.query_relationships(column.id):
            if r.type == "has_field" and r.target_entity_id == column.id:
                return self.store.query_entities_by_ids([r.source_entity_id]).get(r.source_entity_id)
        return None

    # Return a non-failing miss payload with close name suggestions so the agent can self-correct.
    def _not_found(self, name: str) -> dict:
        names = {e.name.lower(): e.name for e in self.store.query_all_entities()}
        close = difflib.get_close_matches(name.lower(), list(names), n=5, cutoff=0.6)
        return {"found": False, "name": name, "did_you_mean": [names[c] for c in close]}

    # Resolve a business term or exact table name to the most curated matching table and its layer siblings.
    def _resolve_table(self, term: str) -> tuple[Entity, list[Entity]] | None:
        """The table a name or business term stands for, and the other tables with the same business meaning
        (most curated first). An exact table name on the cluster is honoured; any other term resolves to the
        most curated table whose name, once layer prefixes and qualifiers are removed, equals the term's."""
        tables = self.store.query_all_entities("EntityType")
        metadata = self.store.query_all_flink_metadata()
        needle = term.strip().lower()

        # Rank table candidates with gold/silver layers ahead of bronze and break ties deterministically by id.
        def curated_first(candidates):
            return sorted(candidates, key=lambda t: (-layer_rank(layer_of(t)), t.id))

        exact = curated_first(t for t in tables if physical_name(t, metadata.get(t.id)).lower() == needle)
        if exact:
            chosen = exact[0]
        else:
            same_term = curated_first(t for t in tables if needle and base_name(t.name) == base_name(needle))
            if not same_term:
                return None
            chosen = same_term[0]
        siblings = curated_first(t for t in tables if t.id != chosen.id and base_name(t.name) == base_name(chosen.name))
        return chosen, siblings

    # Resolve a name to its single best table entity or None when missing.
    def _table(self, name: str) -> Entity | None:
        resolved = self._resolve_table(name)
        return resolved[0] if resolved else None

    # Look up the physical cluster table name used in Flink SQL for an entity.
    def _physical(self, table: Entity) -> str:
        """The name of the table on the cluster."""
        return physical_name(table, self.store.query_flink_metadata(table.id))

    # --- joins ----------------------------------------------------------------------------

    # Compute the shortest join path between two tables and emit a safe FROM clause when temporal rules hold.
    def find_join_path(self, table_a: str, table_b: str) -> dict:
        """Shortest chain of known joins between two tables, with the key columns of every hop and a ready
        FROM clause. Joins are followed in either direction. Temporal joins (FOR SYSTEM_TIME AS OF) are only
        offered when safe: the probing table needs an event-time column, the versioned table an event-time
        column and a primary key, and the join must be used from the probing table to the versioned one.
        Otherwise `safe` is false, `problems` explains why and no FROM clause is generated."""
        a, b = self._table(table_a), self._table(table_b)
        for asked, found in ((table_a, a), (table_b, b)):
            if found is None:
                return {"found": False, "error": f"unknown table '{asked}'", **self._not_found(asked)}
        if a.id == b.id:
            return {"found": True, "safe": True, "path": [self._physical(a)], "hops": [], "problems": [],
                    "from_clause": f"FROM {_quote(self._physical(a))}"}

        edges = [r for r in self.store.query_all_relationships() if r.type == "joins_to"]
        adjacent: dict[str, list[str]] = {}
        for r in edges:
            adjacent.setdefault(r.source_entity_id, []).append(r.target_entity_id)
            adjacent.setdefault(r.target_entity_id, []).append(r.source_entity_id)
        path = shortest_path(adjacent, a.id, b.id)
        if path is None:
            return {"found": False,
                    "reason": f"no join path between '{self._physical(a)}' and '{self._physical(b)}' in the ontology"}

        entities = self.store.query_entities_by_ids(path)
        metadata = {i: self.store.query_flink_metadata(i) for i in path}
        # from here on the entities only supply display names: the names the cluster knows the tables by
        entities = {i: replace(e, name=physical_name(e, metadata[i])) for i, e in entities.items()}
        hops = []
        for u, v in zip(path, path[1:]):
            between = [r for r in edges if {r.source_entity_id, r.target_entity_id} == {u, v}]
            between.sort(key=lambda r: bool(r.metadata.get("temporal")))  # regular joins first, stable
            hops.append(self._hop(u, v, between, entities, metadata))
        problems = [f"{h['from']} -> {h['to']}: {p}" for h in hops for p in h["problems"]]
        return {"found": True, "safe": not problems, "path": [entities[i].name for i in path], "hops": hops,
                "problems": problems,
                "from_clause": None if problems else self._from_clause(hops, metadata, entities, path)}

    # Orient a join edge in traversal order and validate temporal join requirements on both sides.
    def _hop(self, u: str, v: str, between: list[Relationship], entities: dict[str, Entity],
             metadata: dict[str, FlinkMetadata | None]) -> dict:
        chosen, alternatives = between[0], between[1:]
        reverse = chosen.source_entity_id != u
        keys = chosen.metadata.get("keys", [])
        join_type = chosen.metadata.get("join_type") or "inner"
        temporal = bool(chosen.metadata.get("temporal"))
        problems = []
        if temporal:
            left, right = entities[chosen.source_entity_id].name, entities[chosen.target_entity_id].name
            if reverse:
                problems.append(f"temporal join is only valid from {left} to {right}, not from "
                                f"{entities[u].name} to {entities[v].name}")
            for side, table_id in (("left", chosen.source_entity_id), ("right", chosen.target_entity_id)):
                m = metadata.get(table_id)
                if m is None or not m.event_time_column:
                    problems.append(f"temporal join: {side} table '{entities[table_id].name}' has no event time")
            m = metadata.get(chosen.target_entity_id)
            if m is None or not m.primary_key:
                problems.append(f"temporal join: right table '{right}' has no primary key")
        return {
            "from": entities[u].name, "to": entities[v].name,
            "keys": [[b, a] for a, b in keys] if reverse else keys,
            "join_type": _SWAPPED_SIDES.get(join_type, join_type) if reverse else join_type,
            "temporal": temporal, "problems": problems,
            "alternatives": [{"keys": [[b, a] for a, b in r.metadata.get("keys", [])]
                              if r.source_entity_id != u else r.metadata.get("keys", []),
                              "join_type": r.metadata.get("join_type") or "inner",
                              "temporal": bool(r.metadata.get("temporal"))} for r in alternatives],
        }

    # Render validated join hops into a Flink SQL FROM clause with AS OF temporal clauses where needed.
    @staticmethod
    def _from_clause(hops: list[dict], metadata, entities, path: list[str]) -> str:
        lines = [f"FROM {_quote(hops[0]['from'])}"]
        for hop, u in zip(hops, path):
            condition = " AND ".join(
                f"{_quote(hop['from'])}.{_quote(left)} = {_quote(hop['to'])}.{_quote(right)}" for left, right in hop["keys"])
            join = _JOIN_KEYWORDS.get(hop["join_type"], "JOIN")
            as_of = ""
            if hop["temporal"]:
                as_of = f" FOR SYSTEM_TIME AS OF {_quote(hop['from'])}.{_quote(metadata[u].event_time_column)}"
            lines.append(f"  {join} {_quote(hop['to'])}{as_of} ON {condition}")
        return "\n".join(lines)

    # --- search ---------------------------------------------------------------------------

    # Find conceptually similar tables and columns via embeddings while boosting more curated layers.
    def search_semantic(self, query: str, limit: int = 5) -> list[dict]:
        """Concepts whose name and description are closest in meaning to the query, best first. Each hit has
        id, name, type (EntityType = table, ValueType = column), score (cosine similarity, 1.0 = identical),
        description and, for tables, `table_name` (the name to use in SQL) and `layer`; for columns the table
        they belong to. Among nearly equal matches curated tables (gold) rank above staging (silver) and raw
        (bronze) ones."""
        if self.embedding is None:
            raise RuntimeError("semantic search needs an EmbeddingPipeline")
        metadata = self.store.query_all_flink_metadata()
        found = self.store.query_similar_embeddings(self.embedding.embed(query), limit * 3)  # extra, to reorder
        ranked = sorted(found, key=lambda hit: -(hit[1] + (_LAYER_BOOST[layer_of(hit[0])] if hit[0].type == "EntityType" else 0.0)))
        hits = []
        for entity, score in ranked[:limit]:
            hit = {"id": entity.id, "name": entity.name, "type": entity.type, "score": score,
                   "description": entity.description}
            if entity.type == "EntityType":
                hit["table_name"], hit["layer"] = physical_name(entity, metadata.get(entity.id)), layer_of(entity)
            else:
                parent = self._parent_table(entity)
                hit["table"] = parent.name if parent else None
            hits.append(hit)
        return hits

    # --- DDL ------------------------------------------------------------------------------

    # Reconstruct a Flink CREATE TABLE DDL statement from stored ontology columns and metadata.
    def get_table_ddl(self, entity_name: str) -> dict:
        """Flink CREATE TABLE statement rebuilt from the ontology (columns and types in declaration order,
        primary key, watermark, changelog mode, comments). Returns {"found", "ddl", "warnings"}; a column whose
        type is unknown is declared STRING and listed in the warnings."""
        table = self._table(entity_name)
        if table is None:
            return self._not_found(entity_name)
        relationships = [r for r in self.store.query_relationships(table.id)
                         if r.type == "has_field" and r.source_entity_id == table.id]
        columns = self.store.query_entities_by_ids([r.target_entity_id for r in relationships])
        if not columns:
            return {"found": True, "ddl": None, "warnings": [f"no columns known for '{table.name}'"]}
        meta = self.store.query_flink_metadata(table.id)

        warnings, lines = [], []
        for r in relationships:
            column = columns.get(r.target_entity_id)
            if column is None:
                continue
            flink_type = r.metadata.get("flink_type")
            if column.name == ROWTIME:
                lines.append(f"{_quote(ROWTIME)} TIMESTAMP_LTZ(3) NOT NULL METADATA VIRTUAL")
                continue
            if not flink_type:
                warnings.append(f"type of column '{column.name}' is unknown; declared STRING")
            line = f"{_quote(column.name)} {flink_type or 'STRING'}"
            lines.append(line + (f" COMMENT {_comment(column.description)}" if column.description.strip() else ""))
        if meta and meta.event_time_column == ROWTIME and not any(c.name == ROWTIME for c in columns.values()):
            lines.append(f"{_quote(ROWTIME)} TIMESTAMP_LTZ(3) NOT NULL METADATA VIRTUAL")  # implicit on Confluent Cloud
        if meta and meta.primary_key:
            lines.append(f"PRIMARY KEY ({', '.join(_quote(c) for c in meta.primary_key)}) NOT ENFORCED")
        if meta and meta.event_time_column:
            strategy = meta.watermark_strategy or _quote(meta.event_time_column)
            lines.append(f"WATERMARK FOR {_quote(meta.event_time_column)} AS {strategy}")

        name = physical_name(table, meta)
        ddl = f"CREATE TABLE {_quote(name)} (\n" + ",\n".join(f"  {line}" for line in lines) + "\n)"
        if table.description.strip():
            ddl += f" COMMENT {_comment(table.description)}"
        if meta and meta.changelog_mode and meta.changelog_mode != "append":
            ddl += f"\nWITH (\n  'changelog.mode' = '{meta.changelog_mode}'\n)"
        if meta and meta.topic_name and meta.topic_name != name:
            ddl = f"-- Kafka topic: {meta.topic_name}\n" + ddl
        return {"found": True, "ddl": ddl + ";", "warnings": warnings}

    # --- validation -----------------------------------------------------------------------

    # Validate agent-authored Flink SQL against syntax, stored ontology rules, and optional cluster explain.
    def validate_flink_sql(self, sql: str) -> dict:
        """Check Flink SQL before running it: syntax (offline), then names, columns and joins against the
        ontology, and temporal joins on tables without event time (an error). Returns {"valid", "errors",
        "warnings", "checked"}. Warnings are advisory: a table or column may exist without being in the
        ontology. The offline parser does not cover all Flink SQL (process table functions)."""
        return _validate(sql, self.store.load_ontology(), self.explain)
