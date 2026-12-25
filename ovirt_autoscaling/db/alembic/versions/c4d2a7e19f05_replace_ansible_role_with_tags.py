"""drop autoscaling_group.ansible_role, add tags

Revision ID: c4d2a7e19f05
Revises: b7e41c2d9a63
Create Date: 2026-12-25 12:00:00.000000

The role was a parameter of the Jenkins/Ansible provisioning job, which is gone: VMs are
set up by the initialization of their template. Tags are free-form labels of the group.
"""
from typing import Sequence, Union

from alembic import op
import sqlalchemy as sa


# revision identifiers, used by Alembic.
revision: str = 'c4d2a7e19f05'
down_revision: Union[str, None] = 'b7e41c2d9a63'
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade():
    op.add_column('autoscaling_group', sa.Column('tags', sa.JSON(), nullable=True))
    op.execute(sa.table('autoscaling_group', sa.column('tags', sa.JSON())).update().values(tags={}))
    with op.batch_alter_table('autoscaling_group') as batch:
        batch.alter_column('tags', existing_type=sa.JSON(), nullable=False)
        batch.drop_column('ansible_role')


def downgrade():
    op.add_column('autoscaling_group', sa.Column('ansible_role', sa.String(), nullable=False, server_default=''))
    with op.batch_alter_table('autoscaling_group') as batch:
        batch.alter_column('ansible_role', existing_type=sa.String(), server_default=None)
        batch.drop_column('tags')
