"""
══════════════════════════════════════════════════════════════════════════════
MOD-09 · Testing FastAPI at Scale
FastAPI Mastery Curriculum — Advanced Phase

Topics (8/8 from curriculum):
  1. pytest-asyncio setup: asyncio_mode, event_loop fixtures
  2. AsyncClient (httpx) vs TestClient — when to use each
  3. Fixture architecture: db, app, client, auth
  4. Dependency overrides for mocking
  5. Testcontainers for real Postgres/Redis in tests
  6. Factory Boy + async factories
  7. Contract testing with Schemathesis
  8. Performance testing with Locust

Run: .venv/bin/python3 mod09_testing.py
══════════════════════════════════════════════════════════════════════════════
"""

from __future__ import annotations

import asyncio
import time
from typing import Annotated, AsyncGenerator

import httpx
from fastapi import Depends, FastAPI, HTTPException


def section(title: str):
    print(f"\n{'─'*60}\n  {title}\n{'─'*60}")


app = FastAPI(title="MOD-09: Testing at Scale")


# ═════════════════════════════════════════════════════════════════════════════
# TARGET APP (The thing we're testing)
# ═════════════════════════════════════════════════════════════════════════════

async def fetch_external_data() -> dict:
    """In production, calls Stripe/GitHub/etc. We do NOT want this in tests."""
    print("    [REAL] Calling slow external API...")
    await asyncio.sleep(2.0)
    return {"source": "real_api", "data": "production_data"}


class FakeDB:
    def __init__(self):
        self.users = {"alice": {"name": "Alice", "role": "admin"}}

    def get_user(self, name: str) -> dict | None:
        return self.users.get(name)

    def add_user(self, name: str, role: str = "user"):
        self.users[name] = {"name": name, "role": role}


def get_db() -> FakeDB:
    return FakeDB()


DB = Annotated[FakeDB, Depends(get_db)]
ExternalData = Annotated[dict, Depends(fetch_external_data)]


@app.get("/users/{name}")
async def get_user(name: str, db: DB):
    user = db.get_user(name)
    if not user:
        raise HTTPException(status_code=404, detail="User not found")
    return user


@app.post("/users")
async def create_user(name: str, db: DB):
    if db.get_user(name):
        raise HTTPException(status_code=400, detail="User exists")
    db.add_user(name)
    return {"status": "created", "name": name}


@app.get("/external")
async def get_external(data: ExternalData):
    return {"status": "ok", "external": data}


# ═════════════════════════════════════════════════════════════════════════════
# 1. pytest-asyncio Setup
# ═════════════════════════════════════════════════════════════════════════════
"""
THEORY: Configuring pytest for Async FastAPI

  Install: pip install pytest pytest-asyncio httpx

  In pyproject.toml (or pytest.ini):
    [tool.pytest.ini_options]
    asyncio_mode = "auto"        # All async tests run automatically
    # Alternatives:
    # asyncio_mode = "strict"    # Must mark each test with @pytest.mark.asyncio

  WHY "auto" is recommended:
    With "strict", you must decorate every single test:
      @pytest.mark.asyncio
      async def test_something():
          ...
    
    With "auto", any `async def test_` function is automatically async.
    Less boilerplate, fewer mistakes.

  EVENT LOOP FIXTURE:
    By default, pytest-asyncio creates a new event loop per TEST.
    If you need a shared loop (e.g., for DB connections), override:
    
    @pytest.fixture(scope="session")
    def event_loop():
        loop = asyncio.new_event_loop()
        yield loop
        loop.close()
"""


# ═════════════════════════════════════════════════════════════════════════════
# 2. AsyncClient (httpx) vs TestClient — When to Use Each
# ═════════════════════════════════════════════════════════════════════════════
"""
THEORY: The Two Ways to Test FastAPI

  ┌─────────────────────────┬──────────────────────────────────────────────┐
  │ TestClient (Starlette)  │ AsyncClient (httpx)                         │
  ├─────────────────────────┼──────────────────────────────────────────────┤
  │ Synchronous wrapper     │ Native async (runs in event loop)           │
  │ Uses requests under     │ Uses httpx under the hood                   │
  │ the hood                │                                              │
  │ Spins up its own thread │ Shares the test's event loop                │
  │ Supports WebSockets     │ Does NOT support WebSockets                 │
  │ Cannot test lifespan    │ CAN test lifespan events                    │
  │ events properly         │                                              │
  │ Good for: simple tests, │ Good for: everything else, especially async │
  │ WebSocket tests         │ DB tests, lifespan tests                    │
  └─────────────────────────┴──────────────────────────────────────────────┘

  RULE: Use httpx.AsyncClient for everything EXCEPT WebSocket tests.
        Use TestClient ONLY for WebSocket tests.

  httpx.AsyncClient uses ASGITransport to call your ASGI app directly —
  no network, no ports, no server process. It's instantaneous.
"""


# ═════════════════════════════════════════════════════════════════════════════
# 3. Fixture Architecture
# ═════════════════════════════════════════════════════════════════════════════
"""
THEORY: How to Structure Your conftest.py

  The fixture dependency chain in a production test suite:

    event_loop (session) → engine (session) → db_session (function) → client (function)
                                                                         ↓
                                                                    auth_client (function)

  Full conftest.py example:

    # conftest.py
    import asyncio
    import pytest
    import pytest_asyncio
    from httpx import ASGITransport, AsyncClient
    from sqlalchemy.ext.asyncio import create_async_engine, async_sessionmaker, AsyncSession

    from app.main import create_app
    from app.db.session import get_db
    from app.models.base import Base

    # ── Shared event loop for the entire test session ──────────────────────
    @pytest.fixture(scope="session")
    def event_loop():
        loop = asyncio.new_event_loop()
        yield loop
        loop.close()

    # ── Database engine (created once) ─────────────────────────────────────
    @pytest_asyncio.fixture(scope="session")
    async def engine():
        engine = create_async_engine("sqlite+aiosqlite:///:memory:")
        async with engine.begin() as conn:
            await conn.run_sync(Base.metadata.create_all)
        yield engine
        await engine.dispose()

    # ── DB Session per test (with ROLLBACK for isolation) ──────────────────
    @pytest_asyncio.fixture()
    async def db_session(engine):
        '''
        Each test gets its own transaction that is ROLLED BACK at the end.
        This means tests NEVER pollute each other's data. Lightning fast.
        '''
        async with engine.connect() as conn:
            transaction = await conn.begin()
            session_factory = async_sessionmaker(conn, expire_on_commit=False)
            async with session_factory() as session:
                yield session
            await transaction.rollback()  # ← ALL changes erased

    # ── HTTP Client per test ───────────────────────────────────────────────
    @pytest_asyncio.fixture()
    async def client(db_session):
        app = create_app()
        app.dependency_overrides[get_db] = lambda: db_session
        async with AsyncClient(
            transport=ASGITransport(app=app), base_url="http://test"
        ) as c:
            yield c
        app.dependency_overrides.clear()

    # ── Authenticated client ───────────────────────────────────────────────
    @pytest_asyncio.fixture()
    async def auth_client(client):
        # Login and get token
        r = await client.post("/auth/token", data={"username": "test", "password": "test"})
        token = r.json()["access_token"]
        client.headers["Authorization"] = f"Bearer {token}"
        yield client
"""


# ═════════════════════════════════════════════════════════════════════════════
# 4. Dependency Overrides (Live Demo)
# ═════════════════════════════════════════════════════════════════════════════
"""
THEORY: Why Dependency Overrides Beat unittest.mock.patch

  With mock.patch, you mock a specific import path:
    @patch("app.routes.users.fetch_external_data")
    def test_something(mock_fetch):
        mock_fetch.return_value = {"data": "fake"}
        ...
  
  Problems:
    - If you rename the module → test breaks silently
    - If the function is imported differently → mock doesn't intercept
    - mock.patch is untyped — you can return anything, no type safety

  With dependency_overrides:
    app.dependency_overrides[fetch_external_data] = fake_fetch
    
  Benefits:
    - Works regardless of how the function is imported
    - Type-safe: your fake must match the original's return type
    - Clean, explicit, no magic strings
"""

async def test_dependency_overrides():
    section("4. Dependency Overrides (Live Demo)")

    # Define fake dependency
    async def fake_fetch() -> dict:
        print("    [FAKE] Returning instant fake data")
        return {"source": "test_mock", "data": "fake_data"}

    # Apply override
    app.dependency_overrides[fetch_external_data] = fake_fetch

    # Test — should be instant (not 2.0 seconds!)
    start = time.perf_counter()
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        r = await client.get("/external")
        assert r.status_code == 200
        assert r.json()["external"]["source"] == "test_mock"

    elapsed = time.perf_counter() - start
    print(f"  ✓ Test completed in {elapsed:.4f}s (skipped the 2.0s real API call)")

    # ALWAYS clean up
    app.dependency_overrides.clear()


# ═════════════════════════════════════════════════════════════════════════════
# 5. Testcontainers for Real Postgres/Redis in Tests
# ═════════════════════════════════════════════════════════════════════════════
"""
THEORY: Why Use Real Databases in Tests?

  Problem: SQLite behaves differently from Postgres. Your tests pass on SQLite
  but fail in production because Postgres handles JSON, arrays, and constraints
  differently.

  Solution: Testcontainers spins up a real Postgres/Redis Docker container
  for your tests. It auto-starts, gives you the connection URL, and auto-cleans.

    pip install testcontainers[postgres]

    from testcontainers.postgres import PostgresContainer

    @pytest.fixture(scope="session")
    def postgres_url():
        '''Spins up a real Postgres instance for the test session.'''
        with PostgresContainer("postgres:16-alpine") as pg:
            # pg.get_connection_url() returns something like:
            # "postgresql+asyncpg://test:test@localhost:54321/test"
            yield pg.get_connection_url().replace("psycopg2", "asyncpg")

    @pytest_asyncio.fixture(scope="session")
    async def engine(postgres_url):
        engine = create_async_engine(postgres_url)
        async with engine.begin() as conn:
            await conn.run_sync(Base.metadata.create_all)
        yield engine
        await engine.dispose()

  Benefits:
    - Tests run against REAL Postgres (catches Postgres-specific bugs)
    - Fully isolated (fresh container per test session)
    - Works in CI/CD (GitHub Actions, GitLab CI have Docker)
    - No need to install Postgres on developer machines
"""


# ═════════════════════════════════════════════════════════════════════════════
# 6. Factory Boy + Async Factories
# ═════════════════════════════════════════════════════════════════════════════
"""
THEORY: Generating Test Data Without Boilerplate

  Problem: Every test needs users, items, orders with valid data.
  Writing manual dictionaries is tedious and error-prone.

  Factory Boy generates realistic test data:

    pip install factory-boy

    import factory
    from app.models.user import User

    class UserFactory(factory.Factory):
        class Meta:
            model = User

        name = factory.Faker("name")
        email = factory.LazyAttribute(lambda o: f"{o.name.lower().replace(' ', '.')}@test.com")
        hashed_password = factory.LazyFunction(lambda: hash_password("testpass"))
        role = "user"

    # Usage in tests:
    user = UserFactory()                    # Random user
    admin = UserFactory(role="admin")       # Override specific fields
    users = UserFactory.build_batch(50)     # 50 random users at once

  For ASYNC database insertion, combine with your db_session fixture:

    async def create_user(db_session, **overrides):
        user = UserFactory.build(**overrides)  # build() doesn't save to DB
        db_session.add(user)
        await db_session.flush()
        return user

    async def test_list_users(client, db_session):
        for _ in range(10):
            await create_user(db_session)
        r = await client.get("/users")
        assert len(r.json()) == 10
"""


# ═════════════════════════════════════════════════════════════════════════════
# 7. Contract Testing with Schemathesis
# ═════════════════════════════════════════════════════════════════════════════
"""
THEORY: Automated Fuzzing Based on Your OpenAPI Schema

  Problem: You test the happy path, but what about:
    - Sending a 10MB string where a name is expected?
    - Sending negative numbers where a positive int is expected?
    - Sending null where a required field is expected?
    - Unicode, special characters, extremely long strings?

  Schemathesis reads your OpenAPI schema and automatically generates
  THOUSANDS of weird inputs to find bugs you'd never think to test.

    pip install schemathesis

    # Run from the command line:
    schemathesis run http://localhost:8000/openapi.json

    # Or integrate into pytest:
    import schemathesis

    schema = schemathesis.from_asgi("/openapi.json", app=app)

    @schema.parametrize()
    def test_api(case):
        '''
        This single test function runs HUNDREDS of generated test cases.
        Each case is a valid request according to your OpenAPI schema,
        but with random data (edge cases, boundary values, etc.)
        '''
        response = case.call_asgi()
        case.validate_response(response)  # Checks status code matches schema

  What it catches:
    - 500 Internal Server Errors (unhandled exceptions)
    - Response bodies that don't match the declared schema
    - Missing error handling for edge cases
    - Undocumented status codes
"""


# ═════════════════════════════════════════════════════════════════════════════
# 8. Performance Testing with Locust
# ═════════════════════════════════════════════════════════════════════════════
"""
THEORY: Load Testing to Find Your Breaking Point

  Problem: Your API works fine with 1 user. What about 10,000 concurrent users?

  Locust is a Python-based load testing tool with a web UI:

    pip install locust

    # locustfile.py
    from locust import HttpUser, task, between

    class APIUser(HttpUser):
        wait_time = between(0.5, 2.0)  # Random wait between requests

        @task(3)  # Weight: 3x more likely than other tasks
        def list_users(self):
            self.client.get("/api/v1/users")

        @task(1)
        def create_user(self):
            self.client.post("/api/v1/users", json={
                "name": f"user_{random.randint(1, 100000)}",
                "email": f"user{random.randint(1, 100000)}@test.com"
            })

        def on_start(self):
            '''Runs once per simulated user (like login).'''
            r = self.client.post("/auth/token", data={
                "username": "loadtest", "password": "loadtest"
            })
            self.client.headers["Authorization"] = f"Bearer {r.json()['access_token']}"

    # Run:
    locust -f locustfile.py --host=http://localhost:8000
    # Open http://localhost:8089 for the web UI

  Key metrics to watch:
    - p95 response time (95th percentile) — should be < 200ms for API calls
    - Requests per second (RPS)
    - Error rate (should be 0% under normal load)
    - When does the API start returning 503/timeout? (that's your ceiling)
"""


# ═════════════════════════════════════════════════════════════════════════════
# SMOKE TESTS
# ═════════════════════════════════════════════════════════════════════════════

async def run_tests():
    # Live demo: dependency overrides
    await test_dependency_overrides()

    # Live demo: standard httpx.AsyncClient testing
    section("2. httpx.AsyncClient Testing (Live Demo)")
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        # Happy path
        r = await client.get("/users/alice")
        assert r.status_code == 200
        assert r.json()["name"] == "Alice"
        print("  ✓ GET /users/alice → 200 (found)")

        # Not found
        r = await client.get("/users/nonexistent")
        assert r.status_code == 404
        print("  ✓ GET /users/nonexistent → 404 (not found)")

        # Create user
        r = await client.post("/users?name=charlie")
        assert r.status_code == 200
        print("  ✓ POST /users?name=charlie → 200 (created)")

        # Duplicate user
        r = await client.post("/users?name=alice")
        assert r.status_code == 400
        print("  ✓ POST /users?name=alice → 400 (already exists)")


def main():
    print("═" * 60)
    print("  MOD-09: Testing FastAPI at Scale")
    print("═" * 60)
    asyncio.run(run_tests())
    print("\n" + "═" * 60)
    print("  MOD-09 Complete! Key takeaways:")
    print("  • asyncio_mode = 'auto' in pytest config (no manual @pytest.mark.asyncio)")
    print("  • httpx.AsyncClient for everything; TestClient only for WebSocket tests")
    print("  • DB fixtures: rollback transactions for test isolation (no TRUNCATE)")
    print("  • dependency_overrides > mock.patch (type-safe, no magic strings)")
    print("  • Testcontainers: real Postgres in tests (catches SQLite differences)")
    print("  • Factory Boy: generate realistic test data without boilerplate")
    print("  • Schemathesis: auto-fuzz your API from the OpenAPI schema")
    print("  • Locust: load test with a Python DSL and web UI dashboard")
    print("═" * 60)


if __name__ == "__main__":
    main()
