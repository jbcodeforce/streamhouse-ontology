# Vendored from https://github.com/jbcodeforce/migration-to-flink-skills/tree/cc5a359ec617/flink-skill-common/harness/src/flink_skill_common/sqlglot_flink/dialect.py (same author); keep in sync.
# Local changes to upstream: FlinkTokenizer maps ROW to the struct type (ROW<a INT, ...> columns and casts)
# and knows the MATCH_RECOGNIZE keyword.
"""Custom sqlglot dialect for Confluent Cloud Flink SQL."""

from __future__ import annotations

from sqlglot.dialects.spark import Spark
from sqlglot.tokens import TokenType

from streamhouse_ontology.sqlglot_flink.parser import FlinkParser

_SparkTokenizer = Spark.tokenizer_class


class FlinkTokenizer(_SparkTokenizer):
    # Flink spells struct types ROW<...>; ROW(...) constructors still parse as struct calls.
    # Spark has no MATCH_RECOGNIZE keyword, so Flink CEP queries read it as a table alias and fail to parse.
    # SESSION is a window TVF in Flink, not a session parameter.
    # BYTES is the standard Flink binary data type (VARBINARY).
    KEYWORDS = {
        **_SparkTokenizer.KEYWORDS,
        "ROW": TokenType.STRUCT,
        "MATCH_RECOGNIZE": TokenType.MATCH_RECOGNIZE,
        "SESSION": TokenType.VAR,
        "BYTES": TokenType.VARBINARY,
    }


class Flink(Spark):
    """Spark-derived dialect with Flink WATERMARK and METADATA column support."""

    Parser = FlinkParser
    Tokenizer = FlinkTokenizer
    tokenizer_class = FlinkTokenizer
