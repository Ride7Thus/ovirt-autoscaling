"""initial schema of ovirt-autoscaling 2.0

Revision ID: 0a1f6c2e9d40
Revises:
Create Date: 2026-12-25 16:00:00.000000

The 1.x migrations are squashed into this one. A 1.x database is not upgraded in place:
its data is copied into a new 2.0 database with `ovirt-autoscaling-setup db import --from`.

The types come from ovirt_autoscaling.db.types and work on PostgreSQL, MariaDB/MySQL and SQLite.
"""
from typing import Sequence, Union

from alembic import op
import sqlalchemy as sa

from ovirt_autoscaling.db.types import Str, Threshold, Timestamp, UtcDateTime, Uuid, db_now


# revision identifiers, used by Alembic.
revision: str = '0a1f6c2e9d40'
down_revision: Union[str, None] = None
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def _timestamps():
    return [
        sa.Column('created_at', Timestamp(), server_default=db_now(), nullable=False),
        sa.Column('updated_at', Timestamp(), server_default=db_now(), nullable=False),
    ]


def upgrade() -> None:
    op.create_table(
        'cluster_configuration_profile',
        sa.Column('id', Uuid(), nullable=False),
        sa.Column('cpu_max', sa.Integer(), nullable=False),
        sa.Column('ram_max', sa.Integer(), nullable=False),
        *_timestamps(),
        sa.PrimaryKeyConstraint('id'),
    )
    op.create_table(
        'autoscaling_group',
        sa.Column('id', Uuid(), nullable=False),
        sa.Column('name', Str(), nullable=False),
        sa.Column('template_id', Uuid(), nullable=False),
        sa.Column('marked_for_deletion', sa.Boolean(), nullable=False),
        sa.Column('scaling_mode', Str(), server_default='metrics', nullable=False),
        sa.Column('tags', sa.JSON(), nullable=False),
        sa.Column('soft_scale_down_enabled', sa.Boolean(), nullable=False),
        sa.Column('kubernetes_node', sa.Boolean(), nullable=False),
        sa.Column('vm_cpu', sa.Integer(), nullable=True),
        sa.Column('vm_ram', sa.Integer(), nullable=True),
        sa.Column('cluster_configuration_profile_id', Uuid(), nullable=False),
        sa.Column('min_size', sa.Integer(), nullable=False),
        sa.Column('max_size', sa.Integer(), nullable=False),
        sa.Column('desired_capacity', sa.Integer(), nullable=False),
        sa.Column('naming_template', Str(), nullable=False),
        *_timestamps(),
        sa.ForeignKeyConstraint(['cluster_configuration_profile_id'], ['cluster_configuration_profile.id']),
        sa.PrimaryKeyConstraint('id'),
    )
    op.create_table(
        'scaling_rule',
        sa.Column('id', Uuid(), nullable=False),
        sa.Column('metric_name', Str(), nullable=False),
        sa.Column('comparison_operator', Str(), nullable=False),
        sa.Column('adjustment_type', Str(), nullable=False),
        sa.Column('adjustment_value', sa.Integer(), nullable=False),
        sa.Column('evaluation_period', sa.Integer(), nullable=False),
        sa.Column('threshold', Threshold(), nullable=False),
        sa.Column('scaling_rule_type', Str(), nullable=False),
        *_timestamps(),
        sa.Column('autoscaling_group_id', Uuid(), nullable=False),
        sa.ForeignKeyConstraint(['autoscaling_group_id'], ['autoscaling_group.id']),
        sa.PrimaryKeyConstraint('id'),
    )
    op.create_table(
        'instance',
        sa.Column('id', Uuid(), nullable=False),
        sa.Column('instance_id', Uuid(), nullable=False),
        sa.Column('status', Str(), nullable=False),
        sa.Column('provisioned', sa.Boolean(), nullable=False),
        sa.Column('provisioned_at', UtcDateTime(), nullable=True),
        sa.Column('termination_requested', Str(), nullable=True),
        sa.Column('autoscaling_group_id', Uuid(), nullable=True),
        *_timestamps(),
        sa.ForeignKeyConstraint(['autoscaling_group_id'], ['autoscaling_group.id'], ondelete='CASCADE'),
        sa.PrimaryKeyConstraint('id'),
    )
    op.create_table(
        'autoscaling_timer',
        sa.Column('group_id', Uuid(), nullable=False),
        sa.Column('not_before_up', UtcDateTime(), nullable=True),
        sa.Column('not_before_down', UtcDateTime(), nullable=True),
        sa.Column('updated_at', UtcDateTime(), server_default=db_now(), nullable=False),
        sa.ForeignKeyConstraint(['group_id'], ['autoscaling_group.id'], ondelete='CASCADE'),
        sa.PrimaryKeyConstraint('group_id'),
    )
    op.create_table(
        'controller_lease',
        sa.Column('name', Str(), nullable=False),
        sa.Column('holder', Str(), nullable=True),
        sa.Column('expires_at', Timestamp(), nullable=False),
        sa.PrimaryKeyConstraint('name'),
    )


def downgrade() -> None:
    op.drop_table('controller_lease')
    op.drop_table('autoscaling_timer')
    op.drop_table('instance')
    op.drop_table('scaling_rule')
    op.drop_table('autoscaling_group')
    op.drop_table('cluster_configuration_profile')
