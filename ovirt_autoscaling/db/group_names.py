"""
The names of autoscaling groups are unique (2.1). Groups of before that share a name are
renamed by the migration and by the import of a 1.x database, with one rule: the oldest group
(created_at, then id) keeps the name, the others get the start of their id appended, or the
whole id when that is taken as well.

Names are compared by the database, like the unique constraint does: MySQL and MariaDB
usually ignore the case (Prod and prod are the same name), PostgreSQL and SQLite do not.
"""
import sqlalchemy as sa

from ovirt_autoscaling.db.types import Str, Uuid

# The length of the name column in MySQL
MAX_NAME = 255

groups = sa.table(
    "autoscaling_group",
    sa.column("id", Uuid()),
    sa.column("name", Str()),
    sa.column("created_at", sa.DateTime()),
)


def _taken(conn, name: str, group_id, among: list | None) -> bool:
    """Another group (of `among`, if given) has the name"""
    query = sa.select(groups.c.id).where(groups.c.name == name, groups.c.id != group_id)
    if among is not None:
        if not among:
            return False
        query = query.where(groups.c.id.in_(among))
    return conn.execute(query.limit(1)).first() is not None


def unique_name(conn, name: str, group_id, among: list | None = None) -> str:
    """
    The name a group gets on a synchronous connection: its own when no other group (of `among`:
    the groups that keep theirs) has it, else <name>-<first 8 characters of its id>, else
    <name>-<id>
    """
    if not _taken(conn, name, group_id, among):
        return name
    for suffix in (str(group_id)[:8], str(group_id)):
        candidate = f"{name[:MAX_NAME - len(suffix) - 1]}-{suffix}"
        if not _taken(conn, candidate, group_id, None):
            return candidate
    raise RuntimeError(f"No free name for the autoscaling group {group_id} ({name})")
