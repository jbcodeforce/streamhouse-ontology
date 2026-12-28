"""The snapshot runner is the only door to the cluster: it must refuse anything but one SELECT."""
import httpx
import pytest

from query_assistant.snapshot import (
    InfraError, SnapshotError, SnapshotResult, SnapshotRunner, UnsafeSqlError, ensure_single_select,
)

SECRET = "s3cr3t-value-123"


class FakeCursor:
    def __init__(self, conn):
        self.conn = conn
        self.description = [("avg_tx", "DOUBLE"), ("n", "BIGINT")]

    def execute(self, sql, *args, **kwargs):
        self.conn.executed.append(sql)
        if self.conn.error:
            raise self.conn.error

    def fetchall(self):
        return [(4.0, 3)]

    def close(self):
        pass


class FakeConnection:
    def __init__(self, error=None):
        self.executed = []
        self.error = error

    def cursor(self, *args, **kwargs):
        return FakeCursor(self)


def runner_for(connection):
    return SnapshotRunner(lambda: connection)


def test_ensure_single_select_accepts_select_and_with():
    assert ensure_single_select("SELECT 1;") == "SELECT 1"
    sql = "WITH t AS (SELECT 1 AS a) SELECT a FROM t"
    assert ensure_single_select(sql) == sql
    assert ensure_single_select("SELECT 'a;b' AS x") == "SELECT 'a;b' AS x"


@pytest.mark.parametrize("sql", [
    "INSERT INTO t SELECT 1",
    "CREATE TABLE t (a INT)",
    "DROP TABLE t",
    "SELECT 1; SELECT 2",
    "",
])
def test_rejects_insert_ddl_and_multiple_statements(sql):
    with pytest.raises(UnsafeSqlError):
        ensure_single_select(sql)


def test_run_returns_columns_and_rows_from_cursor():
    result = runner_for(FakeConnection()).run("SELECT 1")
    assert result == SnapshotResult(columns=["avg_tx", "n"], rows=[(4.0, 3)])


def test_run_never_sends_unsafe_sql():
    connection = FakeConnection()
    with pytest.raises(UnsafeSqlError):
        runner_for(connection).run("DROP TABLE dim_customers")
    assert connection.executed == []


@pytest.mark.parametrize("error", [
    httpx.ConnectError("connection refused"),
    httpx.ReadTimeout("timed out"),
])
def test_driver_failure_becomes_infra_error(error):
    with pytest.raises(InfraError):
        runner_for(FakeConnection(error=error)).run("SELECT 1")


def test_sql_error_from_cluster_is_snapshot_error_not_infra():
    from confluent_sql import ProgrammingError
    with pytest.raises(SnapshotError) as info:
        runner_for(FakeConnection(error=ProgrammingError("Column 'x' not found"))).run("SELECT x FROM t")
    assert not isinstance(info.value, InfraError)
    assert "Column 'x' not found" in str(info.value)


def test_error_text_has_no_secret(monkeypatch):
    monkeypatch.setenv("FLINK_API_SECRET", SECRET)
    with pytest.raises(InfraError) as info:
        runner_for(FakeConnection(error=httpx.ConnectError(f"auth failed for {SECRET}"))).run("SELECT 1")
    assert SECRET not in str(info.value)


def test_cluster_sql_validation_failure_is_a_sql_error_even_though_the_driver_calls_it_operational():
    # observed live: bad SQL surfaces as OperationalError("... submission failed: SQL validation failed ...")
    from confluent_sql import OperationalError
    message = "Statement 'dbapi-1' submission failed: SQL validation failed.\n\nCaused by: Column 'nope' not found"
    with pytest.raises(SnapshotError) as info:
        runner_for(FakeConnection(error=OperationalError(message))).run("SELECT nope FROM t")
    assert not isinstance(info.value, InfraError)
    assert "Column 'nope' not found" in str(info.value)


def test_other_operational_errors_are_infra():
    from confluent_sql import OperationalError
    with pytest.raises(InfraError):
        runner_for(FakeConnection(error=OperationalError("401 Unauthorized"))).run("SELECT 1")


class ScriptedConnection:
    """Answers each statement from a dict; a value that is an Exception is raised."""

    def __init__(self, answers):
        self.answers = answers

    def cursor(self):
        answers = self.answers

        class Cursor:
            description = [("c",)]

            def execute(self, sql, **kwargs):
                self.sql = sql
                if isinstance(answers[sql], Exception):
                    raise answers[sql]

            def fetchall(self):
                return answers[self.sql]

            def close(self):
                pass

        return Cursor()


def test_table_ddl_uses_show_create_table_with_backticked_name():
    ddl = "CREATE TABLE `src_transactions` (`a` INT)"
    runner = runner_for(ScriptedConnection({"SHOW CREATE TABLE `cdc.public.transactions`": [(ddl,)]}))
    assert runner.table_ddl("cdc.public.transactions") == ddl


def test_table_ddl_falls_back_to_describe_when_not_a_regular_table():
    from confluent_sql import OperationalError
    runner = runner_for(ScriptedConnection({
        "SHOW CREATE TABLE `dim_transactions`": OperationalError("submission failed: Object 'x' is not a regular table."),
        "DESCRIBE `dim_transactions`": [("transaction_id", "STRING", "NOT NULL", "PRIMARY KEY"),
                                        ("amount", "DECIMAL(10, 0)", "NULL", "")],
    }))
    ddl = runner.table_ddl("dim_transactions")
    assert "`dim_transactions`" in ddl and "`transaction_id` STRING NOT NULL" in ddl
    assert "`amount` DECIMAL(10, 0)" in ddl and "PRIMARY KEY" in ddl


def test_connect_from_env_allows_slow_cluster_responses(monkeypatch):
    # observed live: the driver's default 10 s HTTP timeout fails SHOW CREATE TABLE now and then
    captured = {}
    monkeypatch.setattr("query_assistant.snapshot.confluent_sql.connect", lambda **kw: captured.update(kw) or object())
    env = {"FLINK_API_KEY": "k", "FLINK_API_SECRET": "s", "FLINK_ENV_ID": "env-1", "FLINK_ORG_ID": "org-1",
           "FLINK_SNAPSHOT_COMPUTE_POOL_ID": "lfcp-1", "CLOUD_PROVIDER": "aws", "CLOUD_REGION": "us-east-2"}
    from query_assistant.snapshot import connect_from_env
    connect_from_env(env)
    assert captured["timeouts"].httpx_request_timeout_secs >= 30
    assert captured["compute_pool_id"] == "lfcp-1"


@pytest.mark.parametrize("message", [
    "Statement 'dbapi-1' submission failed: Access to INFORMATION_SCHEMA is currently limited. Only basic SQL expressions are supported.",
    "Statement 'dbapi-2' submission failed: Table 'x' does not exist, or you do not have access to it.",
    "Statement 'dbapi-3' submission failed: Function 'FOO' is not supported.",
])
def test_a_statement_the_cluster_refuses_is_a_sql_error_whatever_its_wording(message):
    from confluent_sql import OperationalError
    with pytest.raises(SnapshotError) as info:
        runner_for(FakeConnection(error=OperationalError(message))).run("SELECT 1")
    assert not isinstance(info.value, InfraError)


@pytest.mark.parametrize("message", [
    "Statement 'dbapi-1' submission failed: 401 Unauthorized",
    "Statement 'dbapi-1' submission failed: 403 Forbidden: the API key cannot access this resource",
    "Statement 'dbapi-1' submission failed: compute pool lfcp-1 is exhausted",
    "Statement 'dbapi-1' submission failed: 429 Too Many Requests",
    "Statement 'dbapi-1' submission failed: 503 Service Unavailable",
    "error sending request: ReadTimeout: The read operation timed out",
])
def test_authentication_capacity_and_network_failures_stay_infrastructure_errors(message):
    from confluent_sql import OperationalError
    with pytest.raises(InfraError):
        runner_for(FakeConnection(error=OperationalError(message))).run("SELECT 1")
