from contextlib import asynccontextmanager

from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine
from sqlalchemy.orm import declarative_base

from ovirt_autoscaling import config

DATABASE_URL = config.DATABASE_URL

engine = create_async_engine(DATABASE_URL, echo=False, pool_pre_ping=True)

AsyncSessionLocal = async_sessionmaker(
    bind=engine,
    class_=AsyncSession,
    expire_on_commit=False
)

Base = declarative_base()


@asynccontextmanager
async def get_db():
    """
    Session for background code. An AsyncSession must not be shared between
    concurrently running tasks: every task opens its own session.
    """
    async with AsyncSessionLocal() as session:
        yield session


async def get_session():
    """FastAPI dependency: one session per request."""
    async with AsyncSessionLocal() as session:
        yield session
