"""Medallion layers of tables: which one to prefer when a business term fits several.

Curated dimensions and facts (gold) hold the cleaned business records and are what questions should be asked
of; staging models (silver) sit between; raw sources (bronze) hold the data as it arrived. The layer comes from
the dbt conventions: a dbt source is bronze, `dim_` / `fct_` / `fact_` models are gold, `src_` / `stg_` models
are silver; anything else has no known layer and ranks between silver and bronze.
"""
from streamhouse_ontology.ontology.models import Entity, FlinkMetadata

GOLD_PREFIXES = ("dim_", "fct_", "fact_")
SILVER_PREFIXES = ("src_", "stg_")
_RANK = {"gold": 3, "silver": 2, None: 1, "bronze": 0}


# Classify a table as gold, silver or bronze from dbt naming so the curated one can be preferred.
def layer_of(table: Entity) -> str | None:
    """"gold", "silver", "bronze" or None (unknown) for a table entity."""
    if table.id.startswith("dbt:source:"):
        return "bronze"
    name = table.name.lower()
    if name.startswith(GOLD_PREFIXES):
        return "gold"
    if name.startswith(SILVER_PREFIXES):
        return "silver"
    return None


# Turn a layer into a sortable score so the most curated table wins a business-term lookup.
def layer_rank(layer: str | None) -> int:
    """Higher is more curated: gold 3, silver 2, unknown 1, bronze 0."""
    return _RANK[layer]


# Reduce table names to the business term so raw and curated variants resolve to the same concept.
def base_name(name: str) -> str:
    """The business term inside a table name: lower-cased, one layer prefix and any `catalog.schema.` removed
    (`dim_transactions` and `cdc.public.transactions` are both `transactions`)."""
    name = name.lower().rsplit(".", 1)[-1]
    for prefix in GOLD_PREFIXES + SILVER_PREFIXES:
        if name.startswith(prefix):
            return name[len(prefix):]
    return name


# Return the name Flink must use on the cluster, which can differ from the entity's name.
def physical_name(table: Entity, metadata: FlinkMetadata | None) -> str:
    """The table's name on the cluster: the declared one (a dbt source's identifier), else the entity name."""
    return metadata.table_name if metadata and metadata.table_name else table.name
