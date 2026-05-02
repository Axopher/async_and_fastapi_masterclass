"""
══════════════════════════════════════════════════════════════════════════════
MOD-04 · Dependency Injection System
FastAPI Mastery Curriculum — Intermediate Phase
══════════════════════════════════════════════════════════════════════════════

Run server:  .venv/bin/uvicorn mod04_dependency_injection:app --reload --port 8001
Test:        .venv/bin/python3 mod04_dependency_injection.py  (runs smoke tests)
"""

from __future__ import annotations

import asyncio
from contextlib import asynccontextmanager
from typing import Annotated, AsyncGenerator, Generator
from unittest.mock import AsyncMock

import httpx
import uvicorn
from fastapi import Depends, FastAPI, Header, HTTPException, Request, status


def section(title: str):
    print(f"\n{'─'*60}\n  {title}\n{'─'*60}")


# ─────────────────────────────────────────────────────────────────────────────
# SECTION 1: How FastAPI Resolves Dependency Graphs
# ─────────────────────────────────────────────────────────────────────────────
"""
THEORY:
  FastAPI's DI system works at request time. When a route is called:
    1. FastAPI inspects the function signature
    2. Parameters typed with Depends(...) are treated as dependencies
    3. FastAPI builds a dependency GRAPH (not a chain) — shared deps are
       resolved ONCE per request, even if used by multiple dependants
    4. Dependencies can depend on other dependencies (nested graphs)
    5. The result is injected into the route function

  This is NOT a global IoC container like Spring — it's per-request,
  lazy, and function-scoped by default.
"""

app = FastAPI(title="MOD-04: Dependency Injection")


# ─────────────────────────────────────────────────────────────────────────────
# SECTION 2: Simple Function Dependencies
# ─────────────────────────────────────────────────────────────────────────────

def get_query_params(
    skip: int = 0,
    limit: int = 100,
    search: str | None = None,
) -> dict:
    """Reusable pagination/filtering params — injected as a dict."""
    return {"skip": skip, "limit": limit, "search": search}

# Annotated syntax is cleaner and allows reuse across many routes
Pagination = Annotated[dict, Depends(get_query_params)]

@app.get("/s2/items")
async def list_items(params: Pagination):
    """Pagination injected from shared dependency — no duplication."""
    return {"items": [], "pagination": params}

@app.get("/s2/users")
async def list_users(params: Pagination):
    """Same Pagination dep reused here — FastAPI resolves it once."""
    return {"users": [], "pagination": params}


# ─────────────────────────────────────────────────────────────────────────────
# SECTION 3: Generator Dependencies (yield) — Resource Lifecycle
# ─────────────────────────────────────────────────────────────────────────────
"""
THEORY:
  yield-based dependencies let you manage resource lifecycle:
    - Code BEFORE yield  → setup (open connection, start transaction)
    - yield              → the value injected into the route
    - Code AFTER yield   → teardown (close connection, commit/rollback)

  FastAPI guarantees teardown runs even if the route raises an exception.
  This is the correct pattern for DB sessions, HTTP clients, locks, etc.
"""

class FakeDB:
    """Simulates a database session."""
    def __init__(self, conn_id: int):
        self.conn_id = conn_id
        self._closed = False

    def query(self, sql: str) -> list:
        return [{"result": sql, "conn": self.conn_id}]

    def close(self):
        self._closed = True

_conn_counter = 0

def get_db() -> Generator[FakeDB, None, None]:
    """
    Sync generator dependency — FastAPI runs this in a threadpool if needed.
    For async, use async def get_db() -> AsyncGenerator[FakeDB, None].
    """
    global _conn_counter
    _conn_counter += 1
    db = FakeDB(_conn_counter)
    print(f"  [DB] opened connection #{db.conn_id}")
    try:
        yield db          # injected into route
    finally:
        db.close()        # ALWAYS runs — even on exception
        print(f"  [DB] closed connection #{db.conn_id}")

DB = Annotated[FakeDB, Depends(get_db)]

@app.get("/s3/data")
async def get_data(db: DB):
    results = db.query("SELECT * FROM items")
    return {"results": results}


# ─────────────────────────────────────────────────────────────────────────────
# SECTION 4: Async Dependencies
# ─────────────────────────────────────────────────────────────────────────────
"""
THEORY:
  Use async def for dependencies that do async I/O (DB queries, HTTP calls).
  FastAPI awaits them automatically — no special syntax needed.

  Rule: if your dep does async I/O → async def
        if your dep is pure logic   → def (runs synchronously, fine)
        if your dep blocks (sync I/O) → def + run_in_executor (advanced)
"""

class FakeAsyncDB:
    async def fetch(self, query: str) -> list[dict]:
        await asyncio.sleep(0)   # simulate async query
        return [{"query": query}]
    async def close(self): pass

async def get_async_db() -> AsyncGenerator[FakeAsyncDB, None]:
    db = FakeAsyncDB()
    print("  [AsyncDB] opened")
    try:
        yield db
    finally:
        await db.close()
        print("  [AsyncDB] closed")

AsyncDB = Annotated[FakeAsyncDB, Depends(get_async_db)]

@app.get("/s4/async-data")
async def get_async_data(db: AsyncDB):
    rows = await db.fetch("SELECT * FROM users")
    return {"rows": rows}


# ─────────────────────────────────────────────────────────────────────────────
# SECTION 5: Class-Based Dependencies with __call__
# ─────────────────────────────────────────────────────────────────────────────
"""
THEORY:
  Any callable works as a dependency — including class instances.
  Class-based deps are useful when you need:
    - Configurable behavior (pass args at definition time)
    - Shared state between calls (e.g., a connection pool)
    - Grouping related logic (permission checker, rate limiter)

  The key: FastAPI calls the instance (via __call__), so the class
  acts like a parameterized dependency factory.
"""

class RateLimiter:
    """Configurable rate limiter — instantiated with different limits per route."""
    def __init__(self, max_calls: int, window_seconds: int):
        self.max_calls = max_calls
        self.window = window_seconds
        self._store: dict[str, int] = {}  # ip → count (simplified)

    async def __call__(self, request: Request) -> None:
        client_ip = request.client.host if request.client else "unknown"
        count = self._store.get(client_ip, 0) + 1
        self._store[client_ip] = count
        print(f"  [RateLimit] {client_ip}: {count}/{self.max_calls}")
        if count > self.max_calls:
            raise HTTPException(
                status_code=status.HTTP_429_TOO_MANY_REQUESTS,
                detail=f"Rate limit: {self.max_calls} calls per {self.window}s",
            )

# Different limits for different routes — same class, different instances
strict_limit  = RateLimiter(max_calls=5,  window_seconds=60)
relaxed_limit = RateLimiter(max_calls=100, window_seconds=60)

@app.get("/s5/public",  dependencies=[Depends(relaxed_limit)])
async def public_endpoint():
    return {"message": "public"}

@app.get("/s5/premium", dependencies=[Depends(strict_limit)])
async def premium_endpoint():
    return {"message": "premium — strictly rate limited"}


# ─────────────────────────────────────────────────────────────────────────────
# SECTION 6: Nested / Chained Dependency Graphs
# ─────────────────────────────────────────────────────────────────────────────
"""
THEORY:
  Dependencies can depend on other dependencies — forming a graph.
  FastAPI resolves the graph bottom-up:
    1. Resolve leaf dependencies first
    2. Then resolve dependants
    3. Shared nodes are resolved ONCE (not once per dependent)

  Example graph:
    route
      ├── get_current_user
      │     └── get_db        ← resolved ONCE, shared
      └── get_permissions
            └── get_db        ← same instance reused!
"""

def get_api_key(x_api_key: str = Header(...)) -> str:
    """Extracts API key from header."""
    if x_api_key != "secret-key":
        raise HTTPException(status_code=401, detail="Invalid API key")
    return x_api_key

ApiKey = Annotated[str, Depends(get_api_key)]

def get_current_user(api_key: ApiKey) -> dict:
    """Depends on get_api_key — nested dependency."""
    return {"user": "alice", "key": api_key[:6] + "..."}

CurrentUser = Annotated[dict, Depends(get_current_user)]

def get_permissions(user: CurrentUser) -> list[str]:
    """Depends on get_current_user — another level deep."""
    return ["read", "write"] if user["user"] == "alice" else ["read"]

Permissions = Annotated[list[str], Depends(get_permissions)]

@app.get("/s6/profile")
async def get_profile(user: CurrentUser, perms: Permissions):
    """
    Dependency graph:
      get_profile
        ├── get_current_user → get_api_key
        └── get_permissions  → get_current_user (cached!) → get_api_key (cached!)
    get_api_key runs ONCE despite being needed by two paths.
    """
    return {"user": user, "permissions": perms}


# ─────────────────────────────────────────────────────────────────────────────
# SECTION 7: Dependency Overrides for Testing
# ─────────────────────────────────────────────────────────────────────────────
"""
THEORY:
  app.dependency_overrides is a dict that maps a dependency function
  to a replacement function. FastAPI uses the replacement at runtime.

  This is the correct way to mock dependencies in tests — no patching,
  no monkey-patching, no mocking frameworks needed for the DI layer.

  Pattern:
    app.dependency_overrides[real_dep] = fake_dep
    # run tests
    app.dependency_overrides = {}   # reset
"""

def demo_dependency_overrides():
    section("7. Dependency Overrides for Testing")

    # Override the DB with an in-memory fake
    def fake_db() -> Generator[FakeDB, None, None]:
        yield FakeDB(conn_id=999)

    app.dependency_overrides[get_db] = fake_db
    print("  Override set: get_db → fake_db (conn_id=999)")

    # In a real test, you'd use httpx.AsyncClient here:
    # async with httpx.AsyncClient(app=app, base_url="http://test") as c:
    #     r = await c.get("/s3/data")
    #     assert r.json()["results"][0]["conn"] == 999

    app.dependency_overrides = {}
    print("  Overrides cleared")


# ─────────────────────────────────────────────────────────────────────────────
# SECTION 8: Lifespan — Startup & Shutdown (replaces @app.on_event)
# ─────────────────────────────────────────────────────────────────────────────
"""
THEORY:
  The lifespan context manager replaces the deprecated @app.on_event decorator.
  It runs ONCE when the app starts and ONCE when it shuts down.

  Use it for:
    - Creating connection pools (DB, Redis, HTTP clients)
    - Loading ML models into memory
    - Starting background tasks
    - Graceful cleanup on shutdown

  Resources stored on app.state are accessible via request.app.state
  in any route — a clean way to share app-level singletons.
"""

class AppResources:
    """Holds app-level shared resources."""
    http_client: httpx.AsyncClient
    db_pool_size: int = 0

resources = AppResources()

@asynccontextmanager
async def lifespan(app: FastAPI):
    # ── STARTUP ──────────────────────────────────────────────
    print("\n  [lifespan] startup: initializing resources")
    resources.http_client = httpx.AsyncClient(timeout=10.0)
    resources.db_pool_size = 10
    app.state.resources = resources
    print(f"  [lifespan] HTTP client ready, DB pool size={resources.db_pool_size}")

    yield  # ← app is live here, handling requests

    # ── SHUTDOWN ─────────────────────────────────────────────
    print("\n  [lifespan] shutdown: cleaning up")
    await resources.http_client.aclose()
    print("  [lifespan] HTTP client closed")

# Recreate app with lifespan
app_with_lifespan = FastAPI(title="MOD-04 with Lifespan", lifespan=lifespan)

def get_http_client(request: Request) -> httpx.AsyncClient:
    """Inject the shared HTTP client from app.state."""
    return request.app.state.resources.http_client

HttpClient = Annotated[httpx.AsyncClient, Depends(get_http_client)]

@app_with_lifespan.get("/s8/external")
async def call_external(client: HttpClient):
    """Uses the shared connection-pooled HTTP client."""
    return {"client_is_closed": client.is_closed}


# ─────────────────────────────────────────────────────────────────────────────
# SECTION 9: Scoped Dependencies — Request vs Application Scope
# ─────────────────────────────────────────────────────────────────────────────
"""
THEORY:
  FastAPI has two effective dependency scopes:

  REQUEST scope (default):
    - A new instance created per request
    - Cleaned up after the response is sent
    - Example: DB session, per-request auth

  APPLICATION scope (via lifespan + app.state):
    - Created once at startup, lives for app lifetime
    - Shared across ALL requests
    - Example: connection pools, ML models, config

  There is NO built-in "session scope" — implement it yourself
  if needed (e.g., via a cache keyed on session ID).

  Mental model:
    lifespan → app.state  → APPLICATION scope (shared)
    Depends  → per route  → REQUEST scope (isolated)
"""

_request_count = 0  # simulates request-scoped counter

def get_request_id() -> int:
    global _request_count
    _request_count += 1
    return _request_count

RequestId = Annotated[int, Depends(get_request_id)]

@app.get("/s9/scope-demo")
async def scope_demo(req_id: RequestId):
    """Each call gets a unique request_id — demonstrating request scope."""
    return {"request_id": req_id}


# ─────────────────────────────────────────────────────────────────────────────
# SMOKE TESTS
# ─────────────────────────────────────────────────────────────────────────────

async def run_tests():
    section("Smoke Tests")

    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app),
        base_url="http://test",
    ) as client:

        # S2: pagination params
        r = await client.get("/s2/items?skip=10&limit=5&search=hello")
        assert r.status_code == 200
        assert r.json()["pagination"] == {"skip": 10, "limit": 5, "search": "hello"}
        print("  ✓ S2 pagination params")

        # S3: generator dep (DB session)
        r = await client.get("/s3/data")
        assert r.status_code == 200
        print("  ✓ S3 generator dependency (DB session)")

        # S4: async dep
        r = await client.get("/s4/async-data")
        assert r.status_code == 200
        print("  ✓ S4 async dependency")

        # S5: class-based rate limiter
        r = await client.get("/s5/public")
        assert r.status_code == 200
        print("  ✓ S5 class-based dependency (rate limiter)")

        # S6: nested deps — valid key
        r = await client.get("/s6/profile", headers={"x-api-key": "secret-key"})
        assert r.status_code == 200
        data = r.json()
        assert data["user"]["user"] == "alice"
        assert "write" in data["permissions"]
        print("  ✓ S6 nested dependency graph")

        # S6: nested deps — bad key
        r = await client.get("/s6/profile", headers={"x-api-key": "wrong"})
        assert r.status_code == 401
        print("  ✓ S6 nested dependency — auth failure propagates correctly")

        # S9: request scope counter increments
        r1 = await client.get("/s9/scope-demo")
        r2 = await client.get("/s9/scope-demo")
        assert r2.json()["request_id"] == r1.json()["request_id"] + 1
        print("  ✓ S9 request-scoped dependency")

    # Section 7 — override demo (no server needed)
    demo_dependency_overrides()
    print("  ✓ S7 dependency overrides")


def main():
    print("═" * 60)
    print("  MOD-04: Dependency Injection System")
    print("═" * 60)
    asyncio.run(run_tests())
    print("\n" + "═" * 60)
    print("  MOD-04 Complete! Key takeaways:")
    print("  • FastAPI builds a dep GRAPH — shared deps resolved ONCE/request")
    print("  • yield deps = setup + teardown (DB sessions, clients, locks)")
    print("  • async def dep → awaited automatically by FastAPI")
    print("  • Class with __call__ → configurable, stateful dependency")
    print("  • Nested deps form a tree — FastAPI caches shared nodes")
    print("  • app.dependency_overrides → clean testing without mocks")
    print("  • lifespan → app.state = application-scoped singletons")
    print("  • REQUEST scope = per request | APP scope = lifespan")
    print("═" * 60)
    print("\n  To explore the live API docs:")
    print("  .venv/bin/uvicorn mod04_dependency_injection:app --reload --port 8001")
    print("  Then visit: http://127.0.0.1:8001/docs")


if __name__ == "__main__":
    main()
