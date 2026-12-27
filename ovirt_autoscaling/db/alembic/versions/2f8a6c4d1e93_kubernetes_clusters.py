"""kubernetes clusters: connections to the Kubernetes API of the groups of nodes

Revision ID: 2f8a6c4d1e93
Revises: 9c4e7a2d5b18
Create Date: 2026-12-27 20:00:00.000000

New table kubernetes_cluster; groups get kubernetes_cluster_id (null: the cluster of
[KUBERNETES], as before). No data changes.
"""
from typing import Sequence, Union

from alembic import op
import sqlalchemy as sa

from ovirt_autoscaling.db.types import Str, Timestamp, UtcDateTime, Uuid, db_now


# revision identifiers, used by Alembic.
revision: str = '2f8a6c4d1e93'
down_revision: Union[str, None] = '9c4e7a2d5b18'
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None

GROUP_FK = 'fk_autoscaling_group_kubernetes_cluster'


def upgrade() -> None:
    op.create_table(
        'kubernetes_cluster',
        sa.Column('id', Uuid(), nullable=False),
        sa.Column('name', Str(), nullable=False),
        sa.Column('description', sa.Text(), nullable=True),
        sa.Column('api_url', sa.Text(), nullable=False),
        sa.Column('ca_data', sa.Text(), nullable=True),
        sa.Column('token', sa.Text(), nullable=True),
        sa.Column('revision', sa.Integer(), server_default='1', nullable=False),
        sa.Column('cluster_uid', Str(), nullable=True),
        sa.Column('status', Str(), server_default='Pending', nullable=False),
        sa.Column('status_reason', sa.Text(), nullable=True),
        sa.Column('kubernetes_version', Str(), nullable=True),
        sa.Column('checked_at', UtcDateTime(), nullable=True),
        sa.Column('created_at', Timestamp(), server_default=db_now(), nullable=False),
        sa.Column('updated_at', Timestamp(), server_default=db_now(), nullable=False),
        sa.PrimaryKeyConstraint('id'),
        sa.UniqueConstraint('name', name='uq_kubernetes_cluster_name'),
    )
    with op.batch_alter_table('autoscaling_group') as batch:
        batch.add_column(sa.Column('kubernetes_cluster_id', Uuid(), nullable=True))
        batch.create_foreign_key(GROUP_FK, 'kubernetes_cluster', ['kubernetes_cluster_id'], ['id'])


def downgrade() -> None:
    with op.batch_alter_table('autoscaling_group') as batch:
        batch.drop_constraint(GROUP_FK, type_='foreignkey')
        batch.drop_column('kubernetes_cluster_id')
    op.drop_table('kubernetes_cluster')
