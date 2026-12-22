"""PostgreSQL connection and migration helpers."""
import os
from pathlib import Path

import psycopg

SCHEMA_PATH = Path(__file__).with_name("schema.sql")


def connect(host: str, port: int, user: str, password: str, dbname: str) -> psycopg.Connection:
    """Open an autocommit connection to the ontology database."""
    return psycopg.connect(
        host=host, port=port, user=user, password=password, dbname=dbname, autocommit=True
    )


def connect_url(url: str) -> psycopg.Connection:
    """Open an autocommit connection from a postgresql:// URL."""
    return psycopg.connect(url, autocommit=True)


def migrate(conn: psycopg.Connection, schema_sql_path: Path | str = SCHEMA_PATH,
            embedding_dim: int | None = None) -> None:
    """Apply the schema; every statement is IF NOT EXISTS so reruns are no-ops."""
    if embedding_dim is None:
        embedding_dim = int(os.environ.get("EMBEDDING_DIM", "384"))
    sql = Path(schema_sql_path).read_text()
    if embedding_dim != 384:
        sql = sql.replace("vector(384)", f"vector({embedding_dim})")
    conn.execute(sql)


def _fetch_one(conn: psycopg.Connection, query: str, params=None):
    """Return the first row of a query, or None."""
    return conn.execute(query, params).fetchone()


def _fetch_all(conn: psycopg.Connection, query: str, params=None) -> list:
    """Return all rows of a query."""
    return conn.execute(query, params).fetchall()


def _execute(conn: psycopg.Connection, query: str, params=None) -> None:
    """Run a statement for its side effects."""
    conn.execute(query, params)
