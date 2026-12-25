"""
Brings the database to the newest migration; installations run it instead of `alembic upgrade head`:

    ovirt-autoscaling-setup db upgrade

Some 1.x installations were set up while the migrations were not in git, so their database carries
a revision generated on the host itself, or no revision at all, and `alembic upgrade head` cannot
start from there (one has 35c68715c330: a single "initial" migration with everything up to
cbb4e00bd076). For such a database the newest known revision whose tables and columns all exist
is stamped first, and then the migrations after it are applied.
"""
import ast
import asyncio
from pathlib import Path

from alembic import command
from alembic.config import Config
from alembic.script import ScriptDirectory
from sqlalchemy import inspect, text
from sqlalchemy.ext.asyncio import create_async_engine
from sqlalchemy.pool import NullPool

from ovirt_autoscaling import config


def alembic_config() -> Config:
    """
    Alembic configuration of the installed package: no alembic.ini is needed (it exists only
    for `alembic revision` in a checkout) and the logging setup of the service is kept
    """
    cfg = Config()
    cfg.set_main_option("script_location", str(Path(__file__).resolve().parent / "alembic"))
    return cfg


def created_objects(path) -> set[tuple[str, str]]:
    """(table, column) pairs that upgrade() of a migration creates with op.create_table and op.add_column"""
    tree = ast.parse(Path(path).read_text())
    upgrade = next((node for node in tree.body if isinstance(node, ast.FunctionDef) and node.name == "upgrade"), None)
    objects = set()
    for node in ast.walk(upgrade) if upgrade else ():
        if not (isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute)
                and isinstance(node.func.value, ast.Name) and node.func.value.id == "op" and node.args):
            continue
        if node.func.attr == "create_table":
            columns = node.args[1:]
        elif node.func.attr == "add_column":
            columns = node.args[1:2]
        else:
            continue
        table = _string(node.args[0])
        for column in columns:
            if (isinstance(column, ast.Call) and column.args
                    and "Column" in (getattr(column.func, "attr", None), getattr(column.func, "id", None))):
                name = _string(column.args[0])
                if table and name:
                    objects.add((table, name))
    return objects


def _string(node):
    return node.value if isinstance(node, ast.Constant) and isinstance(node.value, str) else None


def matching_revision(script: ScriptDirectory, tables: dict[str, set[str]]) -> str | None:
    """The newest revision whose tables and columns, and those of every revision before it, exist"""
    if len(script.get_heads()) != 1:
        raise SystemExit(f"alembic/versions has several heads: {', '.join(script.get_heads())}")
    match = None
    for revision in reversed(list(script.walk_revisions())):
        objects = created_objects(revision.path)
        if not all(column in tables.get(table, ()) for table, column in objects):
            break
        if objects:
            match = revision.revision
    return match


async def _read_state(url: str) -> tuple[dict[str, set[str]], set[str]]:
    """The tables with their columns, and the revisions in alembic_version"""
    engine = create_async_engine(url, poolclass=NullPool)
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
        match = matching_revision(script, tables)
        if match is None:
            raise SystemExit(f"The database (revision {found}, tables: {', '.join(sorted(tables))}) matches no "
                             "revision of alembic/versions: bring it to one by hand")
        print(f"The database revision ({found}) is not in alembic/versions; its tables and columns are those "
              f"of {match}, stamping it", flush=True)
        command.stamp(cfg, match, purge=True)
    command.upgrade(cfg, "head")


if __name__ == "__main__":
    migrate()
