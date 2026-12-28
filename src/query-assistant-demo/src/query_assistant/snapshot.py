"""Run one Flink SELECT as a Confluent Cloud snapshot query, and nothing else.

`ensure_single_select` is the guard in front of the cluster. `SnapshotRunner` maps failures to two kinds:
`SnapshotError` (the SQL was wrong: counts against whoever wrote it) and `InfraError` (the cluster or the
network failed: says nothing about the SQL). Error text is scrubbed of secrets taken from the environment.
"""
import os
import re
from collections.abc import Callable, Mapping
from dataclasses import dataclass

import confluent_sql
import httpx
import sqlglot
from sqlglot import exp
from sqlglot.errors import SqlglotError

from streamhouse_ontology.extractors.sql_lineage import DEFAULT_DIALECT, split_statements

_SECRET_HINTS = ("SECRET", "KEY", "TOKEN", "PASSWORD")
_SELECTS = (exp.Select, exp.Union, exp.Subquery)
HTTP_TIMEOUT_S = 45.0  # the driver default of 10 s fails now and then on SHOW CREATE TABLE
RESULTS_WINDOW_S = 120.0  # must exceed one HTTP timeout, or a slow results fetch is not retried


class SnapshotError(RuntimeError):
    """The cluster rejected or failed the statement because of the SQL itself."""


class UnsafeSqlError(SnapshotError):
    """The text is not exactly one SELECT; it was not sent."""


class InfraError(SnapshotError):
    """The cluster or the network failed; the SQL is not to blame."""


@dataclass
class SnapshotResult:
    columns: list[str]
    rows: list[tuple]


def redact(text: str, environ: Mapping[str, str] | None = None) -> str:
    """Replace the value of every credential-looking environment variable found in the text."""
    environ = os.environ if environ is None else environ
    for name, value in environ.items():
        if value and len(value) >= 6 and any(hint in name.upper() for hint in _SECRET_HINTS):
            text = text.replace(value, "***")
    return text


def ensure_single_select(sql: str) -> str:
    """Return the statement without its trailing semicolon, or raise UnsafeSqlError unless it is one SELECT."""
    statements = split_statements(sql)
    if len(statements) != 1:
        raise UnsafeSqlError(f"expected exactly one statement, got {len(statements)}")
    try:
        parsed = sqlglot.parse_one(statements[0], dialect=DEFAULT_DIALECT)
    except SqlglotError as exc:
        raise UnsafeSqlError(f"not parseable as a SELECT: {exc}") from exc
    if not isinstance(parsed, _SELECTS):
        raise UnsafeSqlError(f"only SELECT is allowed, got {type(parsed).__name__}")
    return statements[0]


def connect_from_env(environ: Mapping[str, str] | None = None):
    """Open a confluent-sql connection on the snapshot compute pool from the c360 environment variables."""
    env = os.environ if environ is None else environ
    return confluent_sql.connect(
        flink_api_key=env["FLINK_API_KEY"], flink_api_secret=env["FLINK_API_SECRET"],
        environment_id=env["FLINK_ENV_ID"], organization_id=env["FLINK_ORG_ID"],
        compute_pool_id=env.get("FLINK_SNAPSHOT_COMPUTE_POOL_ID") or env["FLINK_COMPUTE_POOL_ID"],
        cloud_provider=env["CLOUD_PROVIDER"], cloud_region=env["CLOUD_REGION"],
        database=env.get("FLINK_DATABASE"),
        timeouts=confluent_sql.Timeouts(httpx_request_timeout_secs=HTTP_TIMEOUT_S, statement_results_response_wallclock_secs=RESULTS_WINDOW_S),
    )


# The driver reports every statement the cluster refuses as OperationalError ("... submission failed: <why>").
# The why can be anything about the SQL (unknown table, unsupported function, blocked INFORMATION_SCHEMA), so a
# refusal counts as the SQL's fault unless it reads like authentication, capacity or a network problem.
_SQL_FAULT_MARKERS = ("SQL validation failed", "SQL parse failed", "Caused by", "is not a regular table")
_INFRA_PATTERN = re.compile(
    r"unauthorized|forbidden|too many requests|compute pool|exhausted|quota|timed? ?out|unavailable|temporar|"
    r"rate.?limit|\b(?:401|403|429|500|502|503|504)\b", re.IGNORECASE)
_STATEMENT_NAME = re.compile(r"Statement '[^']*'")


def _quote(name: str) -> str:
    return "`" + name.replace("`", "``") + "`"


class SnapshotRunner:
    """Executes guarded SELECTs through a lazily opened connection."""

    def __init__(self, connect: Callable[[], object], timeout_s: float = 120):
        self._connect = connect
        self._connection = None
        self.timeout_s = timeout_s

    def run(self, sql: str) -> SnapshotResult:
        """Run one SELECT as a snapshot query and return its columns and rows."""
        return self._execute(ensure_single_select(sql))

    def table_ddl(self, name: str) -> str:
        """CREATE TABLE text for a table: SHOW CREATE TABLE, or for objects it refuses (tables created by
        dbt streaming models report 'not a regular table') a CREATE TABLE rebuilt from DESCRIBE."""
        quoted = _quote(name)
        try:
            return str(self._execute(f"SHOW CREATE TABLE {quoted}").rows[0][0])
        except SnapshotError as exc:
            if isinstance(exc, InfraError):
                raise
        described = self._execute(f"DESCRIBE {quoted}").rows
        columns = [f"  {_quote(row[0])} {row[1]}" + (" NOT NULL" if "NOT NULL" in (row[2] or "") else "") for row in described]
        keys = [_quote(row[0]) for row in described if "PRIMARY KEY" in (row[3] or "")]
        if keys:
            columns.append(f"  PRIMARY KEY ({', '.join(keys)}) NOT ENFORCED")
        return f"CREATE TABLE {quoted} (\n" + ",\n".join(columns) + "\n)"

    def _execute(self, statement: str) -> SnapshotResult:
        """Send an already vetted statement and map driver failures to SnapshotError or InfraError."""
        try:
            if self._connection is None:
                self._connection = self._connect()
            cursor = self._connection.cursor()
            try:
                cursor.execute(statement, timeout=int(self.timeout_s))
                columns = [d[0] for d in cursor.description or []]
                return SnapshotResult(columns=columns, rows=[tuple(r) for r in cursor.fetchall()])
            finally:
                cursor.close()
        except (confluent_sql.ProgrammingError, confluent_sql.DataError) as exc:
            raise SnapshotError(redact(str(exc))) from None
        except confluent_sql.OperationalError as exc:
            message = redact(str(exc))
            refused = "submission failed" in message and not _INFRA_PATTERN.search(_STATEMENT_NAME.sub("", message))
            if refused or any(marker in message for marker in _SQL_FAULT_MARKERS):
                raise SnapshotError(message) from None
            raise InfraError(f"OperationalError: {message}") from None
        except (httpx.HTTPError, confluent_sql.Error, OSError, TimeoutError) as exc:
            raise InfraError(redact(f"{type(exc).__name__}: {exc}")) from None
