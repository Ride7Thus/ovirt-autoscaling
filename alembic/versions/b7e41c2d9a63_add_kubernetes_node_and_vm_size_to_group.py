from typing import Sequence, Union

from alembic import op
import sqlalchemy as sa


revision: str = 'b7e41c2d9a63'
down_revision: Union[str, None] = '5d1f0c8a7e42'
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade():
    op.add_column(
        'autoscaling_group',
        sa.Column('kubernetes_node', sa.Boolean(), nullable=False, server_default='false')
    )
    op.alter_column('autoscaling_group', 'kubernetes_node', server_default=None)
    op.add_column('autoscaling_group', sa.Column('vm_cpu', sa.Integer(), nullable=True))
    op.add_column('autoscaling_group', sa.Column('vm_ram', sa.Integer(), nullable=True))


def downgrade():
    op.drop_column('autoscaling_group', 'vm_ram')
    op.drop_column('autoscaling_group', 'vm_cpu')
    op.drop_column('autoscaling_group', 'kubernetes_node')
