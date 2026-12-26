"""load balancing: pools of ovirt-provider-ovn, health checks, replacement, standby

Revision ID: 3d7f2a9c6e15
Revises: 8e4b1d6c2a07
Create Date: 2026-12-26 22:00:00.000000

Groups get their health check (type 'ovirt' or 'lb', grace period of 300 s) and the instance
maintenance policy (min/max healthy percentage, null: none). Instances get their health status
and the instance they replace. New tables: lb_attachment (the pools of a group) and
instance_lb_member (the member of an instance in such a pool).
"""
from typing import Sequence, Union

from alembic import op
import sqlalchemy as sa

from ovirt_autoscaling.db.types import Str, Timestamp, UtcDateTime, Uuid, db_now


# revision identifiers, used by Alembic.
revision: str = '3d7f2a9c6e15'
down_revision: Union[str, None] = '8e4b1d6c2a07'
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    with op.batch_alter_table('autoscaling_group') as batch:
        batch.add_column(sa.Column('health_check_type', Str(), server_default='ovirt', nullable=False))
        batch.add_column(sa.Column('health_check_grace_period', sa.Integer(), server_default='300', nullable=False))
        batch.add_column(sa.Column('min_healthy_percentage', sa.Integer(), nullable=True))
        batch.add_column(sa.Column('max_healthy_percentage', sa.Integer(), nullable=True))
    with op.batch_alter_table('instance') as batch:
        batch.add_column(sa.Column('health_status', Str(), server_default='Healthy', nullable=False))
        batch.add_column(sa.Column('health_status_reason', sa.Text(), nullable=True))
        batch.add_column(sa.Column('replacement_of', Uuid(), nullable=True))

    op.create_table(
        'lb_attachment',
        sa.Column('id', Uuid(), nullable=False),
        sa.Column('autoscaling_group_id', Uuid(), nullable=False),
        sa.Column('pool_id', Uuid(), nullable=False),
        sa.Column('loadbalancer_id', Uuid(), nullable=True),
        sa.Column('protocol_port', sa.Integer(), nullable=False),
        sa.Column('subnet_id', Uuid(), nullable=True),
        sa.Column('deregistration_delay', sa.Integer(), server_default='300', nullable=False),
        sa.Column('state', Str(), server_default='Added', nullable=False),
        sa.Column('created_at', Timestamp(), server_default=db_now(), nullable=False),
        sa.Column('updated_at', Timestamp(), server_default=db_now(), nullable=False),
        sa.ForeignKeyConstraint(['autoscaling_group_id'], ['autoscaling_group.id'], ondelete='CASCADE'),
        sa.PrimaryKeyConstraint('id'),
        sa.UniqueConstraint('autoscaling_group_id', 'pool_id', 'protocol_port', name='uq_lb_attachment_pool_port'),
    )
    op.create_table(
        'instance_lb_member',
        sa.Column('id', Uuid(), nullable=False),
        sa.Column('attachment_id', Uuid(), nullable=False),
        sa.Column('autoscaling_group_id', Uuid(), nullable=False),
        sa.Column('instance_id', Uuid(), nullable=False),
        sa.Column('pool_id', Uuid(), nullable=False),
        sa.Column('member_id', Uuid(), nullable=True),
        sa.Column('address', Str(), nullable=False),
        sa.Column('protocol_port', sa.Integer(), nullable=False),
        sa.Column('subnet_id', Uuid(), nullable=True),
        sa.Column('state', Str(), server_default='InService', nullable=False),
        sa.Column('drain_until', UtcDateTime(), nullable=True),
        sa.Column('operating_status', Str(), nullable=True),
        sa.Column('created_at', Timestamp(), server_default=db_now(), nullable=False),
        sa.Column('updated_at', Timestamp(), server_default=db_now(), nullable=False),
        sa.ForeignKeyConstraint(['attachment_id'], ['lb_attachment.id'], ondelete='CASCADE'),
        sa.ForeignKeyConstraint(['autoscaling_group_id'], ['autoscaling_group.id'], ondelete='CASCADE'),
        sa.PrimaryKeyConstraint('id'),
        sa.UniqueConstraint('attachment_id', 'instance_id', name='uq_instance_lb_member'),
    )
    op.create_index('ix_instance_lb_member_instance_id', 'instance_lb_member', ['instance_id'])


def downgrade() -> None:
    # the index goes with its table: MariaDB refuses to drop one a foreign key relies on
    op.drop_table('instance_lb_member')
    op.drop_table('lb_attachment')
    with op.batch_alter_table('instance') as batch:
        batch.drop_column('replacement_of')
        batch.drop_column('health_status_reason')
        batch.drop_column('health_status')
    with op.batch_alter_table('autoscaling_group') as batch:
        batch.drop_column('max_healthy_percentage')
        batch.drop_column('min_healthy_percentage')
        batch.drop_column('health_check_grace_period')
        batch.drop_column('health_check_type')
