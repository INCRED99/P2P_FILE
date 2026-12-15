"""conftest.py - shared pytest setup. pytest loads this file automatically before any test.

What lives here: "fixtures" = setup code that tests ask for by name (a clean Redis, a
RoomStore, a 
). Tests never repeat this setup themselves.

Safety rule: the tests FLUSH a Redis database after every test. So they must never touch
your dev data. Everything here uses Redis DB 15 only, and refuses to run on any other DB.
"""
import os

import pytest
import redis as redis_sync  # synchronous client: used only to flush DB 15 between tests
from fastapi.testclient import TestClient
from redis.asyncio import Redis

# ---- P4 A: point the app at the TEST database through the environment ---------------
# This block must run BEFORE anything imports app.main / app.config. Settings (config.py)
# reads REDIS_URL from the environment, and an environment variable beats the .env file,
# so the app will use DB 15 without a single line of app code changing.
TEST_REDIS_URL = os.getenv("TEST_REDIS_URL", "redis://localhost:6379/15")
if not TEST_REDIS_URL.endswith("/15"):
    # Guard: a typo here would make the per-test flush wipe real data.
    raise RuntimeError(f"Tests only run on Redis DB 15, got {TEST_REDIS_URL!r}")
os.environ["REDIS_URL"] = TEST_REDIS_URL


@pytest.fixture(scope="session", autouse=True)
def _redis_ready():
    """Run once per test session: stop early with a clear message if Redis is not running."""
    r = redis_sync.Redis.from_url(TEST_REDIS_URL)
    try:
        r.ping()
    except redis_sync.ConnectionError:
        pytest.exit("Redis is not reachable. Start it: docker start p2p-redis", returncode=2)
    finally:
        r.close()


@pytest.fixture(autouse=True)
def clean_redis():
    """Isolation: every test starts and ends with an empty DB 15 (rooms AND rate counters).
    autouse=True means no test has to ask for it. It is a plain (sync) function on purpose,
    so it works for both sync and async tests without extra plugin rules."""
    r = redis_sync.Redis.from_url(TEST_REDIS_URL)
    r.flushdb()
    yield
    r.flushdb()
    r.close()


@pytest.fixture
def settings():
    """The app's real Settings object (cached by get_settings), proven to point at DB 15."""
    from app.config import get_settings

    s = get_settings()
    assert s.redis_url == TEST_REDIS_URL, "app is not using the test Redis, refusing to continue"
    return s


@pytest.fixture
async def make_store(settings):
    """Factory: make_store(room_ttl_seconds=1) returns a RoomStore with changed settings.
    Useful for tests that need a short grace period or a tiny rate limit.
    Every Redis client it opens is closed after the test."""
    from app.rooms import RoomStore

    clients: list[Redis] = []

    def _make(**overrides) -> RoomStore:
        client = Redis.from_url(TEST_REDIS_URL, decode_responses=True)  # same flag as main.py
        clients.append(client)
        # model_copy(update=...) = the same settings with only these fields changed.
        return RoomStore(client, settings.model_copy(update=overrides))

    yield _make
    for c in clients:
        await c.aclose()


@pytest.fixture
async def store(make_store):
    """A RoomStore with default settings: what test_rooms.py uses most of the time."""
    return make_store()


@pytest.fixture
def client():
    """P2 A: the whole FastAPI app running inside the test (no second terminal).
    `with TestClient(app)` also runs the lifespan, so app.state.store is created exactly
    like in production. The in-memory socket registry (C4) is a module-level dict, so it
    is emptied before and after to keep tests independent."""
    from app.main import app, registry

    registry.clear()
    with TestClient(app) as c:
        yield c
    registry.clear()