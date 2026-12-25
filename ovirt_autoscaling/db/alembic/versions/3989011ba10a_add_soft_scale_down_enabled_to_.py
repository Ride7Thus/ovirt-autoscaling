"""add soft_scale_down_enabled to autoscaling_group

Revision ID: 3989011ba10a
Revises: a2361c95bf4b
Create Date: 2025-12-26 14:56:41.803249

"""
from typing import Sequence, Union

from alembic import op
import sqlalchemy as sa


# revision identifiers, used by Alembic.
revision: str = '3989011ba10a'
down_revision: Union[str, None] = 'a2361c95bf4b'
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade():
    op.add_column(
        'autoscaling_group', 
        sa.Column('soft_scale_down_enabled', sa.Boolean(), nullable=False, server_default='true')
    )
    op.alter_column('autoscaling_group', 'soft_scale_down_enabled', server_default=None)

def downgrade():
    op.drop_column('autoscaling_group', 'soft_scale_down_enabled')
