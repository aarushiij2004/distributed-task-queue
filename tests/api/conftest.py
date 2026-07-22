"""
Test fixtures for the API service.

The api/ and worker/ services both ship bare-import modules named
config.py, database.py, models.py, redis_client.py, etc. (this is correct
for how they run in their own Docker containers, each with its own
WORKDIR). To avoid those module names colliding in the same pytest
process, api tests and worker tests are run as two separate pytest
invocations, each with only its own service directory on sys.path.
See the "Running tests" section in README.md.
"""
import sys
from pathlib import Path

API_DIR = Path(__file__).resolve().parents[2] / "api"
if str(API_DIR) not in sys.path:
    sys.path.insert(0, str(API_DIR))

import pytest
import pytest_asyncio
from httpx import AsyncClient, ASGITransport
from sqlalchemy.ext.asyncio import create_async_engine, async_sessionmaker
from sqlalchemy.pool import StaticPool

import fakeredis.aioredis as fakeredis_aioredis

from database import Base, get_db  # noqa: E402
from main import app  # noqa: E402

TEST_API_KEY = "dev-secret-key"  # matches config.Settings.API_KEY default


@pytest_asyncio.fixture
async def db_session_factory():
    """Fresh in-memory SQLite DB per test, wired in place of Postgres."""
    engine = create_async_engine(
        "sqlite+aiosqlite:///:memory:",
        connect_args={"check_same_thread": False},
        poolclass=StaticPool,
    )
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)

    session_factory = async_sessionmaker(engine, expire_on_commit=False)

    async def override_get_db():
        async with session_factory() as session:
            try:
                yield session
                await session.commit()
            except Exception:
                await session.rollback()
                raise

    app.dependency_overrides[get_db] = override_get_db
    yield session_factory
    app.dependency_overrides.clear()
    await engine.dispose()


@pytest_asyncio.fixture
async def client(db_session_factory):
    """Async HTTP client against the real FastAPI app, with a fake Redis."""
    app.state.redis = fakeredis_aioredis.FakeRedis(decode_responses=True)
    transport = ASGITransport(app=app)
    async with AsyncClient(transport=transport, base_url="http://test") as ac:
        yield ac


@pytest.fixture
def auth_headers():
    return {"X-API-Key": TEST_API_KEY}
