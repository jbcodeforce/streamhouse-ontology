"""PostgreSQL connection and migration helpers."""
import os
from pathlib import Path

import psycopg
from psycopg import sql
from psycopg.conninfo import conninfo_to_dict, make_conninfo

SCHEMA_PATH = Path(__file__).with_name("schema.sql")


def connect(host: str, port: int, user: str, password: str, dbname: str) -> psycopg.Connection:
    """Open an autocommit connection to the ontology database."""
    return psycopg.connect(
        host=host, port=port, user=user, password=password, dbname=dbname, autocommit=True
    )


def connect_url(url: str) -> psycopg.Connection:
    """Open an autocommit connection from a postgresql:// URL."""
    return psycopg.connect(url, autocommit=True)


def with_database(url: str, dbname: str) -> str:
    """The same connection URL pointing at another database."""
    return make_conninfo(url, dbname=dbname)


def ensure_database(url: str) -> bool:
    """Create the database named in the URL if it does not exist (connects to `postgres`). True if created."""
    name = conninfo_to_dict(url).get("dbname")
    if not name:
        return False
    with psycopg.connect(make_conninfo(url, dbname="postgres"), autocommit=True) as admin:
        if admin.execute("SELECT 1 FROM pg_database WHERE datname = %s", (name,)).fetchone():
            return False
        admin.execute(sql.SQL("CREATE DATABASE {}").format(sql.Identifier(name)))
        return True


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
