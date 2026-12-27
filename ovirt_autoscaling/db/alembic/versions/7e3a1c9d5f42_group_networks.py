"""group networks: vNIC profiles of the groups with their security groups

Revision ID: 7e3a1c9d5f42
Revises: 4a7c9e2b6d58
Create Date: 2026-12-27 23:00:00.000000

Groups get network_interfaces (the NICs of new VMs go on vNIC profiles the service makes on
these networks, with the security groups of the group), instances the profiles they were
launched with, and group_vnic_profile keeps the profiles the service made.

Downgrade: the columns and the table go; the profiles stay in the engine (remove the ones
named asg-<group>-<nic> whose description says "managed by ovirt-autoscaling" by hand).
"""
from typing import Sequence, Union

from alembic import op
import sqlalchemy as sa

from ovirt_autoscaling.db.types import Str, Timestamp, Uuid, db_now


# revision identifiers, used by Alembic.
revision: str = '7e3a1c9d5f42'
down_revision: Union[str, None] = '4a7c9e2b6d58'
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    with op.batch_alter_table('autoscaling_group') as batch:
        batch.add_column(sa.Column('network_interfaces', sa.JSON(), nullable=True))
    with op.batch_alter_table('instance') as batch:
        batch.add_column(sa.Column('vnic_profile_ids', sa.JSON(), nullable=True))
    op.create_table(
        'group_vnic_profile',
        sa.Column('id', Uuid(), nullable=False),
        sa.Column('autoscaling_group_id', Uuid(), nullable=False),
        sa.Column('nic', Str(), nullable=False),
        sa.Column('network_id', Uuid(), nullable=False),
        sa.Column('vnic_profile_id', Uuid(), nullable=True),
        sa.Column('name', Str(), nullable=True),
        sa.Column('security_group_ids', sa.JSON(), nullable=True),
        sa.Column('ports_security_group_ids', sa.JSON(), nullable=True),
        sa.Column('current', sa.Boolean(), server_default=sa.true(), nullable=False),
        sa.Column('created_at', Timestamp(), server_default=db_now(), nullable=False),
        sa.Column('updated_at', Timestamp(), server_default=db_now(), nullable=False),
        sa.PrimaryKeyConstraint('id'),
    )
    op.create_index('ix_group_vnic_profile_autoscaling_group_id', 'group_vnic_profile', ['autoscaling_group_id'])


def downgrade() -> None:
    op.drop_table('group_vnic_profile')
    with op.batch_alter_table('instance') as batch:
        batch.drop_column('vnic_profile_ids')
    with op.batch_alter_table('autoscaling_group') as batch:
        batch.drop_column('network_interfaces')
