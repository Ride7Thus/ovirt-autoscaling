"""lifecycle: hooks, notifications, termination notice, scaling activities

Revision ID: 8e4b1d6c2a07
Revises: 5c8d3b7a1f24
Create Date: 2026-12-26 18:00:00.000000

Instances get their lifecycle state (from status and provisioned), the termination time of the
termination notice, scale-in protection and the token of the VM. Groups get the seconds of the
termination notice (120, as a Spot interruption notice) and the protection of new instances.
New tables: notification_target, lifecycle_hook, lifecycle_action, group_notification and
scaling_activity.
"""
from typing import Sequence, Union

from alembic import op
import sqlalchemy as sa

from ovirt_autoscaling.db.types import Str, Timestamp, UtcDateTime, Uuid, db_now
from ovirt_autoscaling.lifecycle import initial_state


# revision identifiers, used by Alembic.
revision: str = '8e4b1d6c2a07'
down_revision: Union[str, None] = '5c8d3b7a1f24'
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None

instance = sa.table(
    'instance',
    sa.column('id', Uuid()),
    sa.column('status', Str()),
    sa.column('provisioned', sa.Boolean()),
    sa.column('lifecycle_state', Str()),
)


def upgrade() -> None:
    with op.batch_alter_table('autoscaling_group') as batch:
        batch.add_column(sa.Column('termination_notice_seconds', sa.Integer(), server_default='120', nullable=False))
        batch.add_column(sa.Column('new_instances_protected_from_scale_in', sa.Boolean(), server_default=sa.false(),
                                   nullable=False))
    with op.batch_alter_table('instance') as batch:
        batch.add_column(sa.Column('lifecycle_state', Str(), server_default='Pending', nullable=False))
        batch.add_column(sa.Column('termination_time', UtcDateTime(), nullable=True))
        batch.add_column(sa.Column('protected_from_scale_in', sa.Boolean(), server_default=sa.false(), nullable=False))
        batch.add_column(sa.Column('instance_token', Str(), nullable=True))

    bind = op.get_bind()
    for row in bind.execute(sa.select(instance.c.id, instance.c.status, instance.c.provisioned)).all():
        bind.execute(sa.update(instance).where(instance.c.id == row.id)
                     .values(lifecycle_state=initial_state(row.status, bool(row.provisioned))))

    op.create_table(
        'notification_target',
        sa.Column('id', Uuid(), nullable=False),
        sa.Column('name', Str(), nullable=False),
        sa.Column('type', Str(), nullable=False),
        sa.Column('url', sa.Text(), nullable=True),
        sa.Column('topic_arn', sa.Text(), nullable=True),
        sa.Column('region', Str(), nullable=True),
        sa.Column('endpoint_url', sa.Text(), nullable=True),
        sa.Column('access_key_id', Str(), nullable=True),
        sa.Column('exchange', Str(), nullable=True),
        sa.Column('routing_key', Str(), nullable=True),
        sa.Column('verify_tls', sa.Boolean(), server_default=sa.true(), nullable=False),
        sa.Column('ca_file', sa.Text(), nullable=True),
        sa.Column('secret', sa.Text(), nullable=True),
        sa.Column('created_at', Timestamp(), server_default=db_now(), nullable=False),
        sa.Column('updated_at', Timestamp(), server_default=db_now(), nullable=False),
        sa.PrimaryKeyConstraint('id'),
        sa.UniqueConstraint('name', name='uq_notification_target_name'),
    )
    op.create_table(
        'lifecycle_hook',
        sa.Column('id', Uuid(), nullable=False),
        sa.Column('autoscaling_group_id', Uuid(), nullable=False),
        sa.Column('name', Str(), nullable=False),
        sa.Column('transition', Str(), nullable=False),
        sa.Column('default_result', Str(), nullable=False),
        sa.Column('heartbeat_timeout', sa.Integer(), nullable=False),
        sa.Column('notification_target_id', Uuid(), nullable=True),
        sa.Column('notification_metadata', sa.Text(), nullable=True),
        sa.Column('created_at', Timestamp(), server_default=db_now(), nullable=False),
        sa.Column('updated_at', Timestamp(), server_default=db_now(), nullable=False),
        sa.ForeignKeyConstraint(['autoscaling_group_id'], ['autoscaling_group.id'], ondelete='CASCADE'),
        sa.ForeignKeyConstraint(['notification_target_id'], ['notification_target.id'],
                                name='fk_lifecycle_hook_target'),
        sa.PrimaryKeyConstraint('id'),
        sa.UniqueConstraint('autoscaling_group_id', 'name', name='uq_lifecycle_hook_name'),
    )
    op.create_table(
        'lifecycle_action',
        sa.Column('id', Uuid(), nullable=False),
        sa.Column('token', Str(), nullable=False),
        sa.Column('lifecycle_hook_id', Uuid(), nullable=True),
        sa.Column('lifecycle_hook_name', Str(), nullable=False),
        sa.Column('instance_id', Uuid(), nullable=False),
        sa.Column('autoscaling_group_id', Uuid(), nullable=False),
        sa.Column('transition', Str(), nullable=False),
        sa.Column('started_at', UtcDateTime(), nullable=False),
        sa.Column('expires_at', UtcDateTime(), nullable=False),
        sa.Column('global_timeout_at', UtcDateTime(), nullable=False),
        sa.Column('result', Str(), nullable=True),
        sa.Column('completed_at', UtcDateTime(), nullable=True),
        sa.Column('completed_by', Str(), nullable=True),
        sa.Column('notified_at', UtcDateTime(), nullable=True),
        sa.ForeignKeyConstraint(['lifecycle_hook_id'], ['lifecycle_hook.id'], ondelete='SET NULL'),
        sa.ForeignKeyConstraint(['autoscaling_group_id'], ['autoscaling_group.id'], ondelete='CASCADE'),
        sa.PrimaryKeyConstraint('id'),
        sa.UniqueConstraint('token', name='uq_lifecycle_action_token'),
    )
    op.create_index('ix_lifecycle_action_instance_id', 'lifecycle_action', ['instance_id'])
    op.create_table(
        'group_notification',
        sa.Column('autoscaling_group_id', Uuid(), nullable=False),
        sa.Column('notification_target_id', Uuid(), nullable=False),
        sa.Column('events', sa.JSON(), nullable=False),
        sa.Column('created_at', Timestamp(), server_default=db_now(), nullable=False),
        sa.Column('updated_at', Timestamp(), server_default=db_now(), nullable=False),
        sa.ForeignKeyConstraint(['autoscaling_group_id'], ['autoscaling_group.id'], ondelete='CASCADE'),
        sa.ForeignKeyConstraint(['notification_target_id'], ['notification_target.id'],
                                name='fk_group_notification_target'),
        sa.PrimaryKeyConstraint('autoscaling_group_id', 'notification_target_id'),
    )
    op.create_table(
        'scaling_activity',
        sa.Column('id', Uuid(), nullable=False),
        sa.Column('autoscaling_group_id', Uuid(), nullable=False),
        sa.Column('instance_id', Uuid(), nullable=True),
        sa.Column('activity', Str(), nullable=False),
        sa.Column('description', sa.Text(), nullable=False),
        sa.Column('cause', sa.Text(), nullable=True),
        sa.Column('status', Str(), nullable=False),
        sa.Column('status_message', sa.Text(), nullable=True),
        sa.Column('started_at', UtcDateTime(), nullable=False),
        sa.Column('ended_at', UtcDateTime(), nullable=True),
        sa.ForeignKeyConstraint(['autoscaling_group_id'], ['autoscaling_group.id'], ondelete='CASCADE'),
        sa.PrimaryKeyConstraint('id'),
    )
    op.create_index('ix_scaling_activity_group_started', 'scaling_activity', ['autoscaling_group_id', 'started_at'])


def downgrade() -> None:
    # the indexes go with their tables: MariaDB refuses to drop one a foreign key relies on
    op.drop_table('scaling_activity')
    op.drop_table('group_notification')
    op.drop_table('lifecycle_action')
    op.drop_table('lifecycle_hook')
    op.drop_table('notification_target')
    with op.batch_alter_table('instance') as batch:
        batch.drop_column('instance_token')
        batch.drop_column('protected_from_scale_in')
        batch.drop_column('termination_time')
        batch.drop_column('lifecycle_state')
    with op.batch_alter_table('autoscaling_group') as batch:
        batch.drop_column('new_instances_protected_from_scale_in')
        batch.drop_column('termination_notice_seconds')
