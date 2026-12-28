"""A table-centred view of the ontology for building prompts and validating what the LLM answers."""
from dataclasses import dataclass, field

from streamhouse_ontology.ontology.models import Ontology


@dataclass
class Column:
    id: str
    name: str
    type: str | None
    description: str


@dataclass
class Table:
    id: str
    name: str
    description: str
    columns: list[Column] = field(default_factory=list)
    primary_key: list[str] = field(default_factory=list)

    # Find a column case-insensitively so LLM-spelled names can be checked against the real schema.
    def column(self, name: str) -> Column | None:
        return next((c for c in self.columns if c.name.lower() == name.strip().lower()), None)


@dataclass
class Join:
    left: str  # table ids
    right: str
    keys: list[tuple[str, str]]  # (left column, right column), lower-cased


class OntologyIndex:
    """Tables with their columns and the known joins, looked up by name (case-insensitive)."""

    # Build one lookup of tables, columns and known joins from the ontology that every agent shares.
    def __init__(self, ontology: Ontology):
        by_id = {e.id: e for e in ontology.entities}
        self.tables: list[Table] = []
        tables: dict[str, Table] = {}
        for e in ontology.entities:
            if e.type == "EntityType" and "#" not in e.id:  # nested Schema Registry records are not tables
                tables[e.id] = Table(e.id, e.name, e.description, primary_key=ontology.flink_metadata[e.id].primary_key
                                     if e.id in ontology.flink_metadata else [])
                self.tables.append(tables[e.id])
        self.joins: list[Join] = []
        for r in ontology.relationships:
            if r.type == "has_field" and r.source_entity_id in tables and r.target_entity_id in by_id:
                c = by_id[r.target_entity_id]
                tables[r.source_entity_id].columns.append(Column(c.id, c.name, r.metadata.get("flink_type"), c.description))
            elif r.type == "joins_to" and r.source_entity_id in tables and r.target_entity_id in tables:
                self.joins.append(Join(r.source_entity_id, r.target_entity_id,
                                       [(a.lower(), b.lower()) for a, b in r.metadata.get("keys", [])]))
        self._by_name: dict[str, Table] = {}
        for t in self.tables:
            self._by_name.setdefault(t.name.lower(), t)
        self._by_id = tables

    # Resolve a table by name, ignoring case, so proposed tables can be validated against the ontology.
    def table(self, name: str) -> Table | None:
        return self._by_name.get(name.strip().lower())

    # Limit the agents to tables with known columns, since only those can be described or joined.
    def with_columns(self) -> list[Table]:
        """Tables that have at least one known column (the only ones that can be joined or described by column)."""
        return [t for t in self.tables if t.columns]

    # Avoid re-suggesting a join the ontology already has, whichever direction it was written in.
    def knows_join(self, left_id: str, right_id: str, keys: list[tuple[str, str]]) -> bool:
        """Whether the ontology has a join between the two tables with exactly these key pairs, in either direction."""
        wanted = {(a.lower(), b.lower()) for a, b in keys}
        for j in self.joins:
            known = set(j.keys)
            if (j.left, j.right) == (left_id, right_id) and known == wanted:
                return True
            if (j.left, j.right) == (right_id, left_id) and {(b, a) for a, b in known} == wanted:
                return True
        return False

    # Expose the known join graph so new joins can be checked for cycles before being suggested.
    def adjacency(self) -> dict[str, list[str]]:
        """Directed join graph (left to right) over table ids."""
        adjacent: dict[str, list[str]] = {}
        for j in self.joins:
            adjacent.setdefault(j.left, []).append(j.right)
        return adjacent


# Turn a table into compact prompt text so the LLM sees exactly the columns it may talk about.
def render_table(table: Table, descriptions: bool = True) -> str:
    """One table for a prompt: its name and description, then one line per column with type and description."""
    head = f"- {table.name}" + (f": {table.description}" if descriptions and table.description else "")
    lines = [head]
    for c in table.columns:
        line = f"    {c.name} {c.type or '?'}"
        if c.name.lower() in {k.lower() for k in table.primary_key}:
            line += " (primary key)"
        if descriptions and c.description:
            line += f" - {c.description}"
        lines.append(line)
    return "\n".join(lines)


# Show the LLM the joins already known among a batch of tables so it does not repeat them.
def render_known_joins(index: OntologyIndex, table_ids: set[str]) -> str:
    """The known joins among the given tables as `a.x = b.y` lines, or `(none)`."""
    names = {t.id: t.name for t in index.tables}
    lines = []
    for j in index.joins:
        if j.left in table_ids and j.right in table_ids:
            condition = " AND ".join(f"{names[j.left]}.{a} = {names[j.right]}.{b}" for a, b in j.keys)
            lines.append(f"- {condition}")
    return "\n".join(lines) or "(none)"
