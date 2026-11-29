import os
from collections.abc import AsyncGenerator

import pytest
import pytest_asyncio
from db.migrate import upgrade_head
from psycopg_pool import AsyncConnectionPool

from adapters.postgres import PgAuditSink

# Use standard postgres env vars if available, else default to docker-compose settings
POSTGRES_DSN = os.environ.get(
    "POSTGRES_DSN", "postgresql://irm_user:irm_password@localhost:5432/irm_db"
)


@pytest.fixture(scope="session")
def _apply_db_migrations() -> None:
    upgrade_head(POSTGRES_DSN)


@pytest_asyncio.fixture
async def pg_pool(
    _apply_db_migrations: None,
) -> AsyncGenerator[AsyncConnectionPool, None]:
    async with AsyncConnectionPool(POSTGRES_DSN) as pool:
        yield pool


@pytest_asyncio.fixture
async def audit_sink(
    pg_pool: AsyncConnectionPool,
) -> AsyncGenerator[PgAuditSink, None]:
    # Truncate migrated audit.audit_events table for test isolation (DDL owned by libs/db)
    async with pg_pool.connection() as conn:
        async with conn.cursor() as cur:
            await cur.execute("TRUNCATE TABLE audit.audit_events RESTART IDENTITY;")
        await conn.commit()

    sink = PgAuditSink(pg_pool)
    yield sink

    async with pg_pool.connection() as conn:
        async with conn.cursor() as cur:
            await cur.execute("TRUNCATE TABLE audit.audit_events RESTART IDENTITY;")
        await conn.commit()
