import asyncio
from logging.config import fileConfig

from alembic import context
from sqlalchemy.pool import NullPool

from ovirt_autoscaling.db.database import async_url, make_engine
from ovirt_autoscaling.db.models import Base
from ovirt_autoscaling import config as app_config

config = context.config

# [DATABASE] url and schema of the service are the only source of the DB address. With a
# schema (PostgreSQL), search_path puts the tables and alembic_version into it.
url = async_url(app_config.DATABASE_URL)

if config.config_file_name is not None:
    fileConfig(config.config_file_name)

target_metadata = Base.metadata


def _configure(**kwargs):
    context.configure(
        target_metadata=target_metadata,
        compare_type=True,
        # SQLite changes columns by copying the table
        render_as_batch=True,
        **kwargs,
    )


def run_migrations_offline():
    """Run migrations in 'offline' mode."""
    _configure(url=url, literal_binds=True, dialect_opts={"paramstyle": "named"})
    with context.begin_transaction():
        context.run_migrations()


def do_run_migrations(connection):
    _configure(connection=connection)
    with context.begin_transaction():
        context.run_migrations()


async def run_migrations_online():
    """Run migrations in 'online' mode."""
    connectable = make_engine(url, poolclass=NullPool)
    async with connectable.connect() as connection:
        await connection.run_sync(do_run_migrations)
    await connectable.dispose()


if context.is_offline_mode():
    run_migrations_offline()
else:
    asyncio.run(run_migrations_online())
