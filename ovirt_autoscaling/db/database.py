"""
Database engine for PostgreSQL (asyncpg), MariaDB/MySQL (asyncmy) and SQLite (aiosqlite).

- A URL without a driver gets the async one: postgresql:// -> postgresql+asyncpg://, ...
- PostgreSQL: [DATABASE] schema puts the tables (alembic_version included) into that schema,
  e.g. ovirt_autoscaling inside the engine database.
- MariaDB/MySQL: sessions run in UTC, like the SQLite clock, and READ COMMITTED, like PostgreSQL.
- SQLite: WAL, a busy timeout and BEGIN IMMEDIATE, so concurrent writers wait instead of failing.
"""
import sqlite3
from contextlib import asynccontextmanager

from sqlalchemy import event
from sqlalchemy.engine import URL, make_url
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker, create_async_engine
from sqlalchemy.orm import declarative_base

from ovirt_autoscaling import config

ASYNC_DRIVERS = {
    "postgresql": "postgresql+asyncpg",
    "postgres": "postgresql+asyncpg",
    "mysql": "mysql+asyncmy",
    "mariadb": "mariadb+asyncmy",
    "sqlite": "sqlite+aiosqlite",
}
SQLITE_BUSY_TIMEOUT_MS = 30_000


class SqliteConnection(sqlite3.Connection):
    """
    A task cancelled in the middle of a query leaves its cursor open, and SQLite closes such a
    connection only once the cursor is garbage collected: until then its transaction would keep
    the write lock, and every other session would wait for it
    """

    def close(self):
        try:
            if self.in_transaction:
                self.rollback()
        finally:
            super().close()


def async_url(url: str | URL) -> URL:
    url = make_url(url)
    if "+" not in url.drivername:
        try:
            url = url.set(drivername=ASYNC_DRIVERS[url.drivername])
        except KeyError:
            raise ValueError(f"Unsupported database '{url.drivername}': use postgresql, mariadb, mysql or sqlite") from None
    return url


def make_engine(url: str | URL | None = None, schema: str | None = None, **kwargs) -> AsyncEngine:
    """An engine for `url` ([DATABASE] url by default); kwargs go to create_async_engine"""
    url = async_url(url or config.DATABASE_URL)
    schema = config.DATABASE_SCHEMA if schema is None else schema
    backend = url.get_backend_name()
    connect_args = kwargs.pop("connect_args", {})

    if backend == "postgresql":
        if schema:
            connect_args.setdefault("server_settings", {})["search_path"] = schema
        kwargs.setdefault("pool_pre_ping", True)
    elif schema:
        raise ValueError("[DATABASE] schema is supported on PostgreSQL only")
    if backend in ("mysql", "mariadb"):
        kwargs.setdefault("pool_pre_ping", True)
        kwargs.setdefault("pool_recycle", 3600)
        # PostgreSQL semantics: with REPEATABLE READ, MariaDB 11 fails an UPDATE of a row that
        # changed after the transaction read it ("Record has changed since last read")
        kwargs.setdefault("isolation_level", "READ COMMITTED")
    if backend == "sqlite":
        connect_args.setdefault("timeout", SQLITE_BUSY_TIMEOUT_MS / 1000)
        connect_args.setdefault("factory", SqliteConnection)

    engine = create_async_engine(url, connect_args=connect_args, **kwargs)
    if backend in ("mysql", "mariadb"):
        event.listen(engine.sync_engine, "connect", _mysql_on_connect)
    elif backend == "sqlite":
        event.listen(engine.sync_engine, "connect", _sqlite_on_connect)
        event.listen(engine.sync_engine, "begin", _sqlite_on_begin)
    return engine


def _mysql_on_connect(dbapi_connection, connection_record):
    cursor = dbapi_connection.cursor()
    cursor.execute("SET time_zone = '+00:00'")
    cursor.close()


def _sqlite_on_connect(dbapi_connection, connection_record):
    # The driver must not open transactions itself: _sqlite_on_begin does
    dbapi_connection.isolation_level = None
    cursor = dbapi_connection.cursor()
    cursor.execute("PRAGMA journal_mode=WAL")
    cursor.execute(f"PRAGMA busy_timeout={SQLITE_BUSY_TIMEOUT_MS}")
    cursor.execute("PRAGMA foreign_keys=ON")
    cursor.close()


def _sqlite_on_begin(conn):
    # A deferred transaction that reads and then writes fails with "database is locked" when
    # another connection wrote meanwhile; an immediate one waits for the write lock up front
    conn.exec_driver_sql("BEGIN IMMEDIATE")


engine = make_engine()

AsyncSessionLocal = async_sessionmaker(
    bind=engine,
    class_=AsyncSession,
    expire_on_commit=False
)

Base = declarative_base()


@asynccontextmanager
async def get_db():
    """
    Session for background code. An AsyncSession must not be shared between
    concurrently running tasks: every task opens its own session.
    """
    async with AsyncSessionLocal() as session:
        yield session


async def get_session():
    """FastAPI dependency: one session per request."""
    async with AsyncSessionLocal() as session:
        yield session
