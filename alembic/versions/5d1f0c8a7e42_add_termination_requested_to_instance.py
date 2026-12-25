"""add termination_requested to instance

Revision ID: 5d1f0c8a7e42
Revises: cbb4e00bd076
Create Date: 2026-11-09 12:00:00.000000

"""
from typing import Sequence, Union

from alembic import op
import sqlalchemy as sa


# revision identifiers, used by Alembic.
revision: str = '5d1f0c8a7e42'
down_revision: Union[str, None] = 'cbb4e00bd076'
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade():
    # Removal requested via API ('drain' / 'immediate'), see DELETE /instances/{id}
    op.add_column(
        'instance',
        sa.Column('termination_requested', sa.String(), nullable=True)
    )


def downgrade():
    op.drop_column('instance', 'termination_requested')
