"""
Column types and SQL expressions that work on PostgreSQL, MariaDB/MySQL and SQLite.

The migrations import them too, so a migration creates the same columns the models describe.
On PostgreSQL they render the column types 1.x had (UUID, VARCHAR, NUMERIC, TIMESTAMP), so
`db import` copies 1.x rows as they are.
"""
import uuid
from datetime import datetime, timezone

import sqlalchemy as sa
from sqlalchemy.dialects import mysql
from sqlalchemy.ext.compiler import compiles
from sqlalchemy.sql.expression import FunctionElement

_MYSQL = ("mysql", "mariadb")


class Uuid(sa.TypeDecorator):
    """
    UUID (native on PostgreSQL, CHAR(32) elsewhere) that also takes its text form: the
    controller passes oVirt ids as strings, which only asyncpg would accept otherwise
    """
    impl = sa.Uuid
    cache_ok = True

    def process_bind_param(self, value, dialect):
        if isinstance(value, str):
            return uuid.UUID(value)
        return value


def Str():  # noqa: N802 - used like a type
    """VARCHAR; MySQL needs a length"""
    return sa.String().with_variant(sa.String(255), *_MYSQL)


def Threshold():  # noqa: N802
    """A percentage with decimals, read as float (MySQL DECIMAL without precision has no decimals)"""
    return sa.Numeric(asdecimal=False).with_variant(mysql.DECIMAL(10, 4, asdecimal=False), *_MYSQL)


def Timestamp():  # noqa: N802
    """Timestamp on the DB clock without time zone (created_at, ...); microseconds on MySQL too"""
    return sa.DateTime().with_variant(mysql.DATETIME(fsp=6), *_MYSQL)


class UtcDateTime(sa.TypeDecorator):
    """
    An aware datetime written by the application (provisioned_at, cooldowns).

    PostgreSQL keeps TIMESTAMP WITH TIME ZONE; MySQL and SQLite have no time zones, so the value
    is stored as naive UTC. Read values are always aware (UTC).
    """
    impl = sa.DateTime(timezone=True)
    cache_ok = True

    def load_dialect_impl(self, dialect):
        if dialect.name in _MYSQL:
            return dialect.type_descriptor(mysql.DATETIME(fsp=6))
        return dialect.type_descriptor(sa.DateTime(timezone=True))

    def process_bind_param(self, value, dialect):
        if value is None or dialect.name == "postgresql":
            return value
        if value.tzinfo is None:
            raise ValueError("UtcDateTime needs an aware datetime")
        return value.astimezone(timezone.utc).replace(tzinfo=None)

    def process_result_value(self, value, dialect):
        if value is None:
            return None
        if isinstance(value, str):  # SQLite without type detection
            value = datetime.fromisoformat(value)
        return value.replace(tzinfo=timezone.utc) if value.tzinfo is None else value


class db_now(FunctionElement):  # noqa: N801 - reads like a SQL function
    """now() as a server default: MySQL needs the precision of DATETIME(6)"""
    type = sa.DateTime()
    inherit_cache = True


@compiles(db_now)
def _now(element, compiler, **kw):
    return "now()"


@compiles(db_now, "mysql")
@compiles(db_now, "mariadb")
def _mysql_now(element, compiler, **kw):
    return "now(6)"


@compiles(db_now, "sqlite")
def _sqlite_now(element, compiler, **kw):
    # UTC with milliseconds (CURRENT_TIMESTAMP has whole seconds: rows written in the same
    # second would list in no order); compares as text with the values written from Python
    return "(strftime('%Y-%m-%d %H:%M:%f', 'now'))"


class db_now_plus(FunctionElement):  # noqa: N801
    """
    The DB clock (as server_default=now() writes it) plus `seconds` (may be negative).
    Ages are computed on the DB clock, so the naive created_at columns compare safely.
    """
    type = sa.DateTime()
    inherit_cache = True

    def __init__(self, seconds):
        super().__init__(sa.literal(int(seconds), sa.Integer()))


def db_ago(minutes: float) -> db_now_plus:
    return db_now_plus(-round(minutes * 60))


@compiles(db_now_plus, "postgresql")
def _pg_now_plus(element, compiler, **kw):
    return f"(now() + make_interval(secs => {compiler.process(element.clauses, **kw)}))"


@compiles(db_now_plus, "mysql")
@compiles(db_now_plus, "mariadb")
def _mysql_now_plus(element, compiler, **kw):
    return f"(now(6) + INTERVAL {compiler.process(element.clauses, **kw)} SECOND)"


@compiles(db_now_plus, "sqlite")
def _sqlite_now_plus(element, compiler, **kw):
    # CURRENT_TIMESTAMP and datetime() are UTC 'YYYY-MM-DD HH:MM:SS'; values written from
    # Python ('... HH:MM:SS.ffffff') compare correctly as text
    return f"datetime('now', ({compiler.process(element.clauses, **kw)}) || ' seconds')"
