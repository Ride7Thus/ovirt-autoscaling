"""no kubernetes, unique group names

Revision ID: 4a7c9e2b6d58
Revises: 9c4e7a2d5b18
Create Date: 2026-12-27 22:00:00.000000

The service no longer calls Kubernetes (a client such as a Kubernetes service drains its nodes
in lifecycle hooks and sets the capacity itself):
- the scaling policies on cpu_requests / ram_requests are deleted (a warning names each one);
- groups lose kubernetes_node.

The names of groups become unique: of the groups that share a name, the oldest keeps it, the
others get the start of their id appended (a warning names each one; db/group_names.py).

Downgrade: kubernetes_node comes back false and the constraint goes; the deleted policies and
the former names do not come back.
"""
import logging
from typing import Sequence, Union

from alembic import op
import sqlalchemy as sa

from ovirt_autoscaling.db.group_names import groups, unique_name
from ovirt_autoscaling.db.types import Str, Uuid


# revision identifiers, used by Alembic.
revision: str = '4a7c9e2b6d58'
down_revision: Union[str, None] = '9c4e7a2d5b18'
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None

logger = logging.getLogger("alembic.runtime.migration")

REQUEST_METRICS = ("cpu_requests", "ram_requests")
NAME_CONSTRAINT = 'uq_autoscaling_group_name'

rules = sa.table(
    'scaling_rule',
    sa.column('id', Uuid()),
    sa.column('metric_name', Str()),
    sa.column('comparison_operator', Str()),
    sa.column('threshold', sa.Numeric()),
    sa.column('autoscaling_group_id', Uuid()),
)


def _delete_request_policies(conn) -> None:
    query = (
        sa.select(rules.c.id, rules.c.metric_name, rules.c.comparison_operator, rules.c.threshold, groups.c.name)
        .select_from(rules.outerjoin(groups, groups.c.id == rules.c.autoscaling_group_id))
        .where(rules.c.metric_name.in_(REQUEST_METRICS))
    )
    for rule_id, metric, operator, threshold, group in conn.execute(query).all():
        logger.warning(f"Deleting the scaling policy {rule_id} of the group {group}: {metric} {operator} "
                       f"{threshold} (Kubernetes requests are no longer read; the client sets the capacity)")
    conn.execute(sa.delete(rules).where(rules.c.metric_name.in_(REQUEST_METRICS)))


def _rename_duplicates(conn) -> None:
    rows = conn.execute(sa.select(groups.c.id, groups.c.name).order_by(groups.c.created_at, groups.c.id)).all()
    kept = []
    for group_id, name in rows:
        new_name = unique_name(conn, name, group_id, among=kept)
        if new_name != name:
            logger.warning(f"Renaming the autoscaling group {group_id} from {name} to {new_name}: "
                           "the names of groups are unique now")
            conn.execute(sa.update(groups).where(groups.c.id == group_id).values(name=new_name))
        kept.append(group_id)


def upgrade() -> None:
    conn = op.get_bind()
    _delete_request_policies(conn)
    _rename_duplicates(conn)
    with op.batch_alter_table('autoscaling_group') as batch:
        batch.drop_column('kubernetes_node')
        batch.create_unique_constraint(NAME_CONSTRAINT, ['name'])


def downgrade() -> None:
    with op.batch_alter_table('autoscaling_group') as batch:
        batch.drop_constraint(NAME_CONSTRAINT, type_='unique')
        batch.add_column(sa.Column('kubernetes_node', sa.Boolean(), server_default=sa.false(), nullable=False))
