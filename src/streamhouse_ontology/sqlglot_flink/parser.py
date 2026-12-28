# Vendored from https://github.com/jbcodeforce/migration-to-flink-skills/tree/cc5a359ec617/flink-skill-common/harness/src/flink_skill_common/sqlglot_flink/parser.py (same author); keep in sync.
"""Flink SQL parser extensions for Confluent Cloud Flink DDL."""

from __future__ import annotations

from sqlglot import exp
from sqlglot.parsers.spark import SparkParser
from sqlglot.tokens import TokenType

from streamhouse_ontology.sqlglot_flink.expressions import MetadataColumnConstraint, Watermark


class FlinkParser(SparkParser):
    SCHEMA_UNNAMED_CONSTRAINTS = SparkParser.SCHEMA_UNNAMED_CONSTRAINTS | {"WATERMARK"}

    CONSTRAINT_PARSERS = {
        **SparkParser.CONSTRAINT_PARSERS,
        "WATERMARK": lambda self: self._parse_watermark(),
    }

    # Support Flink window TVF TABLE arguments before falling back to standard Spark primary parsing.
    def _parse_primary(self) -> exp.Expr | None:
        # Flink window TVFs: TUMBLE(TABLE clicks, DESCRIPTOR(ts), ...)
        index = self._index
        if self._match(TokenType.TABLE):
            if not self._match(TokenType.L_PAREN, advance=False):
                table = self._try_parse(self._parse_table_parts)
                if table and not self._match(TokenType.L_PAREN, advance=False):
                    return table
            self._retreat(index)
        return super()._parse_primary()

    # Parse Flink WATERMARK FOR <column> AS <expr> table constraints into a Watermark AST node.
    def _parse_watermark(self) -> Watermark:
        self._match_text_seq("FOR")
        column = self._parse_column()
        self._match_text_seq("AS")
        expression = self._parse_expression()
        return self.expression(Watermark(column=column, expression=expression))

    # Parse Flink METADATA FROM/VIRTUAL column constraints before delegating other column constraints.
    def _parse_column_constraint(self) -> exp.ColumnConstraint | None:
        if self._match_text_seq("METADATA", advance=False):
            self._match_text_seq("METADATA")
            from_key = None
            virtual = False
            if self._match_text_seq("FROM"):
                from_key = self._parse_string()
            if self._match_text_seq("VIRTUAL"):
                virtual = True
            elif from_key is None and self._match_text_seq("FROM"):
                from_key = self._parse_string()
            kind = MetadataColumnConstraint(from_key=from_key, virtual=virtual)
            return self.expression(exp.ColumnConstraint(kind=kind))
        return super()._parse_column_constraint()
