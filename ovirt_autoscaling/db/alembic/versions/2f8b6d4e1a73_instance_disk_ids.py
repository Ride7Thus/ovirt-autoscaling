"""instance disk ids: the disks a VM was created with

Revision ID: 2f8b6d4e1a73
Revises: 7e3a1c9d5f42
Create Date: 2026-12-28 12:00:00.000000

Instances get disk_ids: the disks their VM was created with. Only these are deleted with the
VM, every other disk is detached first and stays in oVirt. Instances of earlier versions have
none (null): their VM keeps the disks not named like a disk of its template (ovirt.OwnDisks).

Downgrade: the column goes; a VM deleted by an earlier version takes every attached disk with it.
"""
from typing import Sequence, Union

from alembic import op
import sqlalchemy as sa


# revision identifiers, used by Alembic.
revision: str = '2f8b6d4e1a73'
down_revision: Union[str, None] = '7e3a1c9d5f42'
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    with op.batch_alter_table('instance') as batch:
        batch.add_column(sa.Column('disk_ids', sa.JSON(), nullable=True))


def downgrade() -> None:
    with op.batch_alter_table('instance') as batch:
        batch.drop_column('disk_ids')
