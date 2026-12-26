"""launch templates

Revision ID: 5c8d3b7a1f24
Revises: 0a1f6c2e9d40
Create Date: 2026-12-26 12:00:00.000000

Groups launch the version of a launch template instead of an oVirt template with vm_cpu /
vm_ram. Every group gets a launch template of its own whose v1 holds what the group launched
(its template_id, vm_cpu and vm_ram); its instances are recorded as launched from v1.
The downgrade puts template_id / vm_cpu / vm_ram of the version a group uses back.
"""
from typing import Sequence, Union

from alembic import op
import sqlalchemy as sa

from ovirt_autoscaling.db.launch_v1 import launch_templates_for
from ovirt_autoscaling.db.types import Str, Timestamp, Uuid, db_now


# revision identifiers, used by Alembic.
revision: str = '5c8d3b7a1f24'
down_revision: Union[str, None] = '0a1f6c2e9d40'
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None

GROUP_FK = 'fk_autoscaling_group_launch_template'

# The tables as this migration sees them (not the models, which change later)
launch_template = sa.table(
    'launch_template',
    sa.column('id', Uuid()),
    sa.column('name', Str()),
    sa.column('description', Str()),
    sa.column('default_version', sa.Integer()),
    sa.column('latest_version', sa.Integer()),
)
launch_template_version = sa.table(
    'launch_template_version',
    sa.column('id', Uuid()),
    sa.column('launch_template_id', Uuid()),
    sa.column('version_number', sa.Integer()),
    sa.column('description', Str()),
    sa.column('template_id', Uuid()),
    sa.column('cpu', sa.Integer()),
    sa.column('memory_gb', sa.Integer()),
    sa.column('vnic_profiles', sa.JSON()),
    sa.column('custom_properties', sa.JSON()),
    sa.column('tags', sa.JSON()),
)
autoscaling_group = sa.table(
    'autoscaling_group',
    sa.column('id', Uuid()),
    sa.column('name', Str()),
    sa.column('created_at', Timestamp()),
    sa.column('template_id', Uuid()),
    sa.column('vm_cpu', sa.Integer()),
    sa.column('vm_ram', sa.Integer()),
    sa.column('launch_template_id', Uuid()),
    sa.column('launch_template_version', Str()),
)
instance = sa.table(
    'instance',
    sa.column('autoscaling_group_id', Uuid()),
    sa.column('launch_template_id', Uuid()),
    sa.column('launch_template_version', sa.Integer()),
)


def upgrade() -> None:
    op.create_table(
        'launch_template',
        sa.Column('id', Uuid(), nullable=False),
        sa.Column('name', Str(), nullable=False),
        sa.Column('description', Str(), nullable=True),
        sa.Column('default_version', sa.Integer(), nullable=False),
        sa.Column('latest_version', sa.Integer(), nullable=False),
        sa.Column('created_at', Timestamp(), server_default=db_now(), nullable=False),
        sa.Column('updated_at', Timestamp(), server_default=db_now(), nullable=False),
        sa.PrimaryKeyConstraint('id'),
        sa.UniqueConstraint('name', name='uq_launch_template_name'),
    )
    op.create_table(
        'launch_template_version',
        sa.Column('id', Uuid(), nullable=False),
        sa.Column('launch_template_id', Uuid(), nullable=False),
        sa.Column('version_number', sa.Integer(), nullable=False),
        sa.Column('description', Str(), nullable=True),
        sa.Column('template_id', Uuid(), nullable=False),
        sa.Column('cluster_id', Uuid(), nullable=True),
        sa.Column('cpu', sa.Integer(), nullable=True),
        sa.Column('memory_gb', sa.Integer(), nullable=True),
        sa.Column('instance_type_id', Uuid(), nullable=True),
        sa.Column('cpu_profile_id', Uuid(), nullable=True),
        sa.Column('disk_size_gb', sa.Integer(), nullable=True),
        sa.Column('vnic_profiles', sa.JSON(), nullable=False),
        sa.Column('placement', sa.JSON(), nullable=True),
        sa.Column('custom_properties', sa.JSON(), nullable=False),
        sa.Column('initialization', sa.JSON(), nullable=True),
        sa.Column('init_kind', Str(), nullable=True),
        sa.Column('tags', sa.JSON(), nullable=False),
        sa.Column('created_at', Timestamp(), server_default=db_now(), nullable=False),
        sa.ForeignKeyConstraint(['launch_template_id'], ['launch_template.id'], ondelete='CASCADE'),
        sa.PrimaryKeyConstraint('id'),
        sa.UniqueConstraint('launch_template_id', 'version_number', name='uq_launch_template_version'),
    )
    with op.batch_alter_table('autoscaling_group') as batch:
        batch.add_column(sa.Column('launch_template_id', Uuid(), nullable=True))
        batch.add_column(sa.Column('launch_template_version', Str(), server_default='$Default', nullable=False))
    with op.batch_alter_table('instance') as batch:
        batch.add_column(sa.Column('launch_template_id', Uuid(), nullable=True))
        batch.add_column(sa.Column('launch_template_version', sa.Integer(), nullable=True))

    _make_v1()

    with op.batch_alter_table('autoscaling_group') as batch:
        batch.alter_column('launch_template_id', existing_type=Uuid(), nullable=False)
        batch.create_foreign_key(GROUP_FK, 'launch_template', ['launch_template_id'], ['id'])
        batch.drop_column('template_id')
        batch.drop_column('vm_cpu')
        batch.drop_column('vm_ram')


def _make_v1() -> None:
    bind = op.get_bind()
    groups = [dict(row._mapping) for row in bind.execute(
        sa.select(autoscaling_group.c.id, autoscaling_group.c.name, autoscaling_group.c.template_id,
                  autoscaling_group.c.vm_cpu, autoscaling_group.c.vm_ram)
        .order_by(autoscaling_group.c.created_at, autoscaling_group.c.id)
    )]
    templates, versions, by_group = launch_templates_for(groups)
    if not templates:
        return
    bind.execute(sa.insert(launch_template), templates)
    bind.execute(sa.insert(launch_template_version), versions)
    for group_id, template_id in by_group.items():
        bind.execute(
            sa.update(autoscaling_group)
            .where(autoscaling_group.c.id == group_id)
            .values(launch_template_id=template_id, launch_template_version='$Default')
        )
        bind.execute(
            sa.update(instance)
            .where(instance.c.autoscaling_group_id == group_id)
            .values(launch_template_id=template_id, launch_template_version=1)
        )


def downgrade() -> None:
    with op.batch_alter_table('autoscaling_group') as batch:
        batch.add_column(sa.Column('template_id', Uuid(), nullable=True))
        batch.add_column(sa.Column('vm_cpu', sa.Integer(), nullable=True))
        batch.add_column(sa.Column('vm_ram', sa.Integer(), nullable=True))

    _restore_template_ids()

    with op.batch_alter_table('autoscaling_group') as batch:
        batch.alter_column('template_id', existing_type=Uuid(), nullable=False)
        batch.drop_constraint(GROUP_FK, type_='foreignkey')
        batch.drop_column('launch_template_version')
        batch.drop_column('launch_template_id')
    with op.batch_alter_table('instance') as batch:
        batch.drop_column('launch_template_version')
        batch.drop_column('launch_template_id')
    op.drop_table('launch_template_version')
    op.drop_table('launch_template')


def _restore_template_ids() -> None:
    """Every group gets template_id / vm_cpu / vm_ram of the version it launches"""
    bind = op.get_bind()
    groups = bind.execute(sa.select(
        autoscaling_group.c.id, autoscaling_group.c.launch_template_version,
        launch_template.c.id.label('template'), launch_template.c.default_version, launch_template.c.latest_version,
    ).join(launch_template, launch_template.c.id == autoscaling_group.c.launch_template_id)).all()
    for group in groups:
        ref = group.launch_template_version
        number = {'$Default': group.default_version, '$Latest': group.latest_version}.get(ref) or int(ref)
        version = bind.execute(sa.select(
            launch_template_version.c.template_id, launch_template_version.c.cpu, launch_template_version.c.memory_gb,
        ).where(
            launch_template_version.c.launch_template_id == group.template,
            launch_template_version.c.version_number == number,
        )).one()
        bind.execute(
            sa.update(autoscaling_group)
            .where(autoscaling_group.c.id == group.id)
            .values(template_id=version.template_id, vm_cpu=version.cpu, vm_ram=version.memory_gb)
        )
