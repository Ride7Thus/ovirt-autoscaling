"""suspended processes of the groups, who marked an instance unhealthy

Revision ID: d4a9c6e2f718
Revises: b3f1d7a95e28
Create Date: 2027-01-01 21:00:00.000000

Groups get suspended_processes (null: none is suspended), instances health_status_source. The
instances that are unhealthy now keep null: they are not set healthy by a health check.

Downgrade: the columns go, and with them every suspension: the controller replaces unhealthy
instances again.
"""
from typing import Sequence, Union

from alembic import op
import sqlalchemy as sa

from ovirt_autoscaling.db.types import Str


# revision identifiers, used by Alembic.
revision: str = 'd4a9c6e2f718'
down_revision: Union[str, None] = 'b3f1d7a95e28'
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    with op.batch_alter_table('autoscaling_group') as batch:
        batch.add_column(sa.Column('suspended_processes', sa.JSON(), nullable=True))
    with op.batch_alter_table('instance') as batch:
        batch.add_column(sa.Column('health_status_source', Str(), nullable=True))


def downgrade() -> None:
    with op.batch_alter_table('instance') as batch:
        batch.drop_column('health_status_source')
    with op.batch_alter_table('autoscaling_group') as batch:
        batch.drop_column('suspended_processes')
