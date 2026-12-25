"""add soft_scale_down_enabled and provisioned_at

Revision ID: cbb4e00bd076
Revises: 3989011ba10a
Create Date: 2025-12-26 16:27:53.619071

"""
from typing import Sequence, Union

from alembic import op
import sqlalchemy as sa


# revision identifiers, used by Alembic.
revision: str = 'cbb4e00bd076'
down_revision: Union[str, None] = '3989011ba10a'
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade():
    # Add provisioned_at to instance
    op.add_column(
        'instance',
        sa.Column('provisioned_at', sa.TIMESTAMP(timezone=True), nullable=True)
    )


def downgrade():
    op.drop_column('instance', 'provisioned_at')
