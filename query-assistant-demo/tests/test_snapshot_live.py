"""Opt-in checks against Confluent Cloud: RUN_LIVE=1 with the c360 environment variables exported."""
import os

import pytest

from query_assistant.snapshot import SnapshotError, SnapshotRunner, connect_from_env

pytestmark = pytest.mark.skipif(os.environ.get("RUN_LIVE") != "1", reason="set RUN_LIVE=1 to query Confluent Cloud")


@pytest.fixture(scope="module")
def runner():
    return SnapshotRunner(connect_from_env)


def test_snapshot_returns_rows(runner):
    result = runner.run("SELECT COUNT(*) AS n FROM dim_customers")
    assert result.columns == ["n"] and result.rows[0][0] > 0
    print(result)


def test_bad_sql_is_a_sql_error(runner):
    with pytest.raises(SnapshotError, match="nope"):
        runner.run("SELECT nope FROM dim_customers")


def test_table_ddl_for_regular_and_streaming_tables(runner):
    assert "transaction_id" in runner.table_ddl("cdc.public.transactions")
    assert "transacted_at" in runner.table_ddl("dim_transactions")
