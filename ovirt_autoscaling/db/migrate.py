"""
Brings the database to the newest migration (`ovirt-autoscaling-setup db upgrade`).

A database of ovirt-autoscaling 1.x (its own migrations, or none recorded) is not upgraded in
place: it is refused, and its data is copied into a new database with
`ovirt-autoscaling-setup db import --from <its URL>`.
"""
import asyncio
from pathlib import Path

from alembic import command
from alembic.config import Config
from alembic.script import ScriptDirectory
from sqlalchemy import inspect, text
from sqlalchemy.pool import NullPool

from ovirt_autoscaling import config
from ovirt_autoscaling.db.database import make_engine
from ovirt_autoscaling.db.setup import SetupError


def alembic_config() -> Config:
    """
    Alembic configuration of the installed package: no alembic.ini is needed (it exists only
    for `alembic revision` in a checkout) and the logging setup of the service is kept
    """
    cfg = Config()
    cfg.set_main_option("script_location", str(Path(__file__).resolve().parent / "alembic"))
    return cfg


async def _read_state(url: str) -> tuple[dict[str, set[str]], set[str]]:
    """The tables with their columns, and the revisions in alembic_version"""
    engine = make_engine(url, poolclass=NullPool)
    try:
        async with engine.connect() as conn:
            return await conn.run_sync(_inspect)
    finally:
        await engine.dispose()


def _inspect(conn):
    inspector = inspect(conn)
    tables = {table: {column["name"] for column in inspector.get_columns(table)}
              for table in inspector.get_table_names()}
    revisions = set()
    if tables.pop("alembic_version", None) is not None:
        revisions = {row[0] for row in conn.execute(text("SELECT version_num FROM alembic_version"))}
    return tables, revisions


def migrate(cfg: Config | None = None) -> None:
    cfg = cfg or alembic_config()
    script = ScriptDirectory.from_config(cfg)
    tables, revisions = asyncio.run(_read_state(config.DATABASE_URL))
    known = {revision.revision for revision in script.walk_revisions()}
    if revisions - known or (tables and not revisions):
        found = ", ".join(sorted(revisions)) or "none"
        raise SetupError(
            f"The database has tables ({', '.join(sorted(tables))}) of no known revision (found: {found}). "
            "A 1.x database is not upgraded in place: point [DATABASE] url to a new database and copy the "
            "data with `ovirt-autoscaling-setup db import --from <URL of the old one>`"
        )
    command.upgrade(cfg, "head")


if __name__ == "__main__":
    migrate()
