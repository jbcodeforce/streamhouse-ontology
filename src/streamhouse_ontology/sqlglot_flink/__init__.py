# Vendored from https://github.com/jbcodeforce/migration-to-flink-skills/tree/cc5a359ec617/flink-skill-common/harness/src/flink_skill_common/sqlglot_flink/__init__.py (same author); keep in sync.
"""Register the Flink sqlglot dialect for offline SQL validation."""

from streamhouse_ontology.sqlglot_flink.dialect import Flink
from streamhouse_ontology.sqlglot_flink.expressions import MetadataColumnConstraint, Watermark

__all__ = ["Flink", "MetadataColumnConstraint", "Watermark"]
