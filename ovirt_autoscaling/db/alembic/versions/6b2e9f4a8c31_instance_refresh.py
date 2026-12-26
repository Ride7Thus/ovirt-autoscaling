"""instance refresh, maximum instance lifetime, rebalance recommendation

Revision ID: 6b2e9f4a8c31
Revises: 3d7f2a9c6e15
Create Date: 2026-12-27 10:00:00.000000

Groups get max_instance_lifetime (seconds, null: no limit), instances the time since which they
are scheduled to be replaced (rebalance_recommended_at). New table: instance_refresh.
"""
from typing import Sequence, Union

from alembic import op
import sqlalchemy as sa

from ovirt_autoscaling.db.types import Str, Timestamp, UtcDateTime, Uuid, db_now


# revision identifiers, used by Alembic.
revision: str = '6b2e9f4a8c31'
down_revision: Union[str, None] = '3d7f2a9c6e15'
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    with op.batch_alter_table('autoscaling_group') as batch:
        batch.add_column(sa.Column('max_instance_lifetime', sa.Integer(), nullable=True))
    with op.batch_alter_table('instance') as batch:
        batch.add_column(sa.Column('rebalance_recommended_at', UtcDateTime(), nullable=True))

    op.create_table(
        'instance_refresh',
        sa.Column('id', Uuid(), nullable=False),
        sa.Column('autoscaling_group_id', Uuid(), nullable=False),
        sa.Column('status', Str(), nullable=False),
        sa.Column('status_reason', sa.Text(), nullable=True),
        sa.Column('desired_launch_template_id', Uuid(), nullable=True),
        sa.Column('desired_launch_template_version', Str(), nullable=True),
        sa.Column('previous_launch_template_id', Uuid(), nullable=True),
        sa.Column('previous_launch_template_version', Str(), nullable=True),
        sa.Column('target_launch_template_id', Uuid(), nullable=True),
        sa.Column('target_launch_template_version', sa.Integer(), nullable=True),
        sa.Column('min_healthy_percentage', sa.Integer(), nullable=False),
        sa.Column('max_healthy_percentage', sa.Integer(), nullable=False),
        sa.Column('instance_warmup', sa.Integer(), nullable=False),
        sa.Column('skip_matching', sa.Boolean(), nullable=False),
        sa.Column('checkpoint_percentages', sa.JSON(), nullable=True),
        sa.Column('checkpoint_delay', sa.Integer(), nullable=False),
        sa.Column('auto_rollback', sa.Boolean(), nullable=False),
        sa.Column('scale_in_protected_instances', Str(), nullable=False),
        sa.Column('instance_ids', sa.JSON(), nullable=True),
        sa.Column('instances_to_update', sa.Integer(), nullable=False),
        sa.Column('percentage_complete', sa.Integer(), nullable=False),
        sa.Column('last_checkpoint', sa.Integer(), nullable=False),
        sa.Column('checkpoint_until', UtcDateTime(), nullable=True),
        sa.Column('start_time', UtcDateTime(), nullable=True),
        sa.Column('end_time', UtcDateTime(), nullable=True),
        sa.Column('created_at', Timestamp(), server_default=db_now(), nullable=False),
        sa.Column('updated_at', Timestamp(), server_default=db_now(), nullable=False),
        sa.ForeignKeyConstraint(['autoscaling_group_id'], ['autoscaling_group.id'], ondelete='CASCADE'),
        sa.PrimaryKeyConstraint('id'),
    )
    op.create_index('ix_instance_refresh_group', 'instance_refresh', ['autoscaling_group_id'])


def downgrade() -> None:
    # the index goes with its table: MariaDB refuses to drop one a foreign key relies on
    op.drop_table('instance_refresh')
    with op.batch_alter_table('instance') as batch:
        batch.drop_column('rebalance_recommended_at')
    with op.batch_alter_table('autoscaling_group') as batch:
        batch.drop_column('max_instance_lifetime')
