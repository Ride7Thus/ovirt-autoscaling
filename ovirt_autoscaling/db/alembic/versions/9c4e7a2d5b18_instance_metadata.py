"""instance metadata: the lifecycle helper of launch template versions

Revision ID: 9c4e7a2d5b18
Revises: 6b2e9f4a8c31
Create Date: 2026-12-27 18:00:00.000000

Launch template versions get lifecycle_helper (true: cloud-init guests get the lifecycle helper
through their metadata); the versions there are keep it on.
"""
from typing import Sequence, Union

from alembic import op
import sqlalchemy as sa


# revision identifiers, used by Alembic.
revision: str = '9c4e7a2d5b18'
down_revision: Union[str, None] = '6b2e9f4a8c31'
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    with op.batch_alter_table('launch_template_version') as batch:
        batch.add_column(sa.Column('lifecycle_helper', sa.Boolean(), server_default=sa.true(), nullable=False))


def downgrade() -> None:
    with op.batch_alter_table('launch_template_version') as batch:
        batch.drop_column('lifecycle_helper')
