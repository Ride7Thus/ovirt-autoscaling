"""group affinity: affinity groups of the autoscaling groups, instances waiting for a host

Revision ID: b3f1d7a95e28
Revises: 2f8b6d4e1a73
Create Date: 2027-01-01 20:00:00.000000

Groups get affinity (an affinity group the service makes, or existing ones), instances the
affinity groups the service added their VM to and why their VM cannot be placed yet, and
group_affinity_group keeps the affinity groups the service made.

Downgrade: the columns and the table go; the affinity groups stay in the engine (remove the
ones named asg-<group> whose description says "managed by ovirt-autoscaling" by hand).
"""
from typing import Sequence, Union

from alembic import op
import sqlalchemy as sa

from ovirt_autoscaling.db.types import Str, Timestamp, Uuid, db_now


# revision identifiers, used by Alembic.
revision: str = 'b3f1d7a95e28'
down_revision: Union[str, None] = '2f8b6d4e1a73'
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    with op.batch_alter_table('autoscaling_group') as batch:
        batch.add_column(sa.Column('affinity', sa.JSON(), nullable=True))
    with op.batch_alter_table('instance') as batch:
        batch.add_column(sa.Column('affinity_group_ids', sa.JSON(), nullable=True))
        batch.add_column(sa.Column('placement_reason', sa.Text(), nullable=True))
        batch.add_column(sa.Column('placement_changed_at', Timestamp(), nullable=True))
    op.create_table(
        'group_affinity_group',
        sa.Column('id', Uuid(), nullable=False),
        sa.Column('autoscaling_group_id', Uuid(), nullable=False),
        sa.Column('cluster_id', Uuid(), nullable=False),
        sa.Column('affinity_group_id', Uuid(), nullable=True),
        sa.Column('name', Str(), nullable=True),
        sa.Column('current', sa.Boolean(), server_default=sa.true(), nullable=False),
        sa.Column('created_at', Timestamp(), server_default=db_now(), nullable=False),
        sa.Column('updated_at', Timestamp(), server_default=db_now(), nullable=False),
        sa.PrimaryKeyConstraint('id'),
    )
    op.create_index('ix_group_affinity_group_autoscaling_group_id', 'group_affinity_group', ['autoscaling_group_id'])


def downgrade() -> None:
    op.drop_table('group_affinity_group')
    with op.batch_alter_table('instance') as batch:
        batch.drop_column('placement_changed_at')
        batch.drop_column('placement_reason')
        batch.drop_column('affinity_group_ids')
    with op.batch_alter_table('autoscaling_group') as batch:
        batch.drop_column('affinity')
