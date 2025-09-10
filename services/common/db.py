from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine
from sqlalchemy.sql import text

from services.common.config import settings

"""Database client and session management."""

engine = create_async_engine(
    settings.POSTGRES_DSN,
    pool_pre_ping=True,
    echo=False,
)

AsyncSessionFactory = async_sessionmaker(
    engine,
    autoflush=False,
    expire_on_commit=False,
)


async def get_db_session():
    """Provide a database session."""
    async with AsyncSessionFactory() as session:
        yield session


async def db_healthcheck() -> dict[str, str]:
    """Perform a healthcheck on the database."""
    async with engine.connect() as conn:
        await conn.execute(text("SELECT 1"))
    return {"status": "ok"}
