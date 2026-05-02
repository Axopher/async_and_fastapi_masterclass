"""
══════════════════════════════════════════════════════════════════════════════
MOD-08 · Caching, Background Jobs & Queues
FastAPI Mastery Curriculum — Advanced Phase

Topics (8/8 from curriculum):
  1. Redis with aioredis/redis-py async — patterns
  2. Cache-aside, write-through, cache invalidation strategies
  3. FastAPI BackgroundTasks — limitations
  4. Celery with FastAPI — integration patterns
  5. ARQ — async job queue (Redis-backed)
  6. Task result tracking and progress reporting via SSE
  7. Cron-style scheduling with APScheduler
  8. Idempotency keys for safe retries

Run: .venv/bin/python3 mod08_caching_queues.py
══════════════════════════════════════════════════════════════════════════════
"""

from __future__ import annotations

import asyncio
import hashlib
import json
import time
import uuid
from typing import Annotated, Any

import httpx
from fastapi import BackgroundTasks, Depends, FastAPI, Header, Request, Response


def section(title: str):
    print(f"\n{'─'*60}\n  {title}\n{'─'*60}")


app = FastAPI(title="MOD-08: Caching, Background Jobs & Queues")


# ═════════════════════════════════════════════════════════════════════════════
# 1. Redis with async — Patterns
# ═════════════════════════════════════════════════════════════════════════════
"""
THEORY: Redis in Production FastAPI Apps

  Redis is an in-memory data store. It's used for:
    - Caching (fast reads, skip the DB)
    - Session storage
    - Rate limiting counters
    - Pub/Sub messaging
    - Job queues (ARQ, Celery)
    - Distributed locks

  The modern Python Redis client (`redis-py`) has native async support:

    import redis.asyncio as redis

    # Create a connection pool (share across the app)
    pool = redis.ConnectionPool.from_url("redis://localhost", max_connections=20)
    client = redis.Redis(connection_pool=pool)

    # Basic operations (all async)
    await client.set("user:1", json.dumps(user_data), ex=3600)  # ex=TTL in seconds
    data = await client.get("user:1")                            # returns bytes or None
    await client.delete("user:1")

    # Pipeline (batch multiple commands in one round-trip)
    async with client.pipeline(transaction=True) as pipe:
        pipe.set("key1", "val1")
        pipe.set("key2", "val2")
        pipe.incr("counter")
        results = await pipe.execute()  # One round-trip for all 3 commands

  LIFESPAN INTEGRATION (FastAPI):
    from contextlib import asynccontextmanager

    @asynccontextmanager
    async def lifespan(app):
        app.state.redis = redis.from_url("redis://localhost")
        yield
        await app.state.redis.close()

    app = FastAPI(lifespan=lifespan)
"""

# For the demo, we simulate Redis with an in-memory dictionary
class FakeRedis:
    """Simulates Redis for the demo. In production, use redis.asyncio."""
    def __init__(self):
        self._store: dict[str, tuple[Any, float]] = {}  # key → (value, expires_at)
    
    async def get(self, key: str) -> Any | None:
        entry = self._store.get(key)
        if entry is None:
            return None
        value, expires_at = entry
        if expires_at > 0 and time.time() > expires_at:
            del self._store[key]
            return None
        return value
    
    async def set(self, key: str, value: Any, ex: int = 0):
        expires_at = time.time() + ex if ex > 0 else 0
        self._store[key] = (value, expires_at)
    
    async def delete(self, key: str):
        self._store.pop(key, None)
    
    async def exists(self, key: str) -> bool:
        return await self.get(key) is not None

cache = FakeRedis()


# ═════════════════════════════════════════════════════════════════════════════
# 2. Caching Strategies
# ═════════════════════════════════════════════════════════════════════════════
"""
THEORY: The Three Core Caching Strategies

  ┌─────────────────────────────────────────────────────────────────────────┐
  │ STRATEGY 1: Cache-Aside (Lazy Population)                             │
  │                                                                        │
  │   GET /users/1                                                        │
  │   1. Check cache for "user:1"                                         │
  │   2. Cache HIT  → return cached data immediately                     │
  │   3. Cache MISS → query DB → store result in cache → return          │
  │                                                                        │
  │   Pros: Simple, only caches what's actually requested                 │
  │   Cons: First request is always slow (cold cache)                     │
  │   Use when: Read-heavy workloads, data doesn't change often          │
  ├─────────────────────────────────────────────────────────────────────────┤
  │ STRATEGY 2: Write-Through                                             │
  │                                                                        │
  │   POST /users (create user)                                           │
  │   1. Write to DB                                                      │
  │   2. Write to cache (same data)                                       │
  │   3. Return response                                                  │
  │                                                                        │
  │   Pros: Cache is always up-to-date                                    │
  │   Cons: Every write is slower (DB + cache). Caches data never read.  │
  │   Use when: Data is read immediately after being written              │
  ├─────────────────────────────────────────────────────────────────────────┤
  │ STRATEGY 3: Cache Invalidation (Write-Behind / Bust on Write)         │
  │                                                                        │
  │   PUT /users/1 (update user)                                          │
  │   1. Write to DB                                                      │
  │   2. DELETE cache key "user:1"                                        │
  │   3. Next GET will re-populate cache from DB (cache-aside)           │
  │                                                                        │
  │   "There are only two hard things in CS: cache invalidation and       │
  │    naming things." — Phil Karlton                                     │
  └─────────────────────────────────────────────────────────────────────────┘
"""

# Simulated slow database
FAKE_DB = {
    "user:1": {"id": 1, "name": "Alice", "role": "admin"},
    "user:2": {"id": 2, "name": "Bob", "role": "user"},
}

async def fetch_from_db(key: str) -> dict | None:
    print(f"    [DB] Slow query for '{key}'...")
    await asyncio.sleep(0.3)
    return FAKE_DB.get(key)


@app.get("/s2/users/{user_id}")
async def get_user_cached(user_id: int):
    """Cache-Aside pattern with TTL."""
    cache_key = f"user:{user_id}"
    
    # 1. Check cache
    cached = await cache.get(cache_key)
    if cached:
        print(f"    [Cache] HIT for {cache_key}")
        return json.loads(cached)
    
    # 2. Cache miss → fetch from DB
    print(f"    [Cache] MISS for {cache_key}")
    data = await fetch_from_db(cache_key)
    if not data:
        return Response(status_code=404)
    
    # 3. Store in cache with 60s TTL
    await cache.set(cache_key, json.dumps(data), ex=60)
    return data


@app.put("/s2/users/{user_id}")
async def update_user(user_id: int, name: str):
    """Cache invalidation (bust on write)."""
    cache_key = f"user:{user_id}"
    
    # 1. Update DB
    if cache_key in FAKE_DB:
        FAKE_DB[cache_key]["name"] = name
    
    # 2. Invalidate cache (next read will re-populate)
    await cache.delete(cache_key)
    print(f"    [Cache] Invalidated {cache_key}")
    
    return {"status": "updated", "cache": "invalidated"}


# ═════════════════════════════════════════════════════════════════════════════
# 3. FastAPI BackgroundTasks — Limitations
# ═════════════════════════════════════════════════════════════════════════════
"""
THEORY: What BackgroundTasks Can and Cannot Do

  CAN:
    ✓ Send a single email after registering a user
    ✓ Write an audit log entry
    ✓ Trigger a webhook notification
    ✓ Clean up temporary files

  CANNOT:
    ✗ Survive a server restart (tasks live in memory)
    ✗ Retry on failure (no retry mechanism)
    ✗ Run across multiple workers (in-process only)
    ✗ Track task status or progress
    ✗ Handle CPU-bound work (blocks the event loop)
    ✗ Guarantee execution (if server crashes, task is lost)

  If you need ANY of the "cannot" features → use ARQ or Celery.
"""

async def send_email_bg(email: str, message: str):
    """Simulated email sending — runs after HTTP response."""
    print(f"  [BG] Sending email to {email}: '{message}'")
    await asyncio.sleep(0.3)
    print(f"  [BG] Email sent to {email}")


@app.post("/s3/register")
async def register(email: str, bg: BackgroundTasks):
    bg.add_task(send_email_bg, email, "Welcome!")
    return {"status": "created", "email_queued": True}


# ═════════════════════════════════════════════════════════════════════════════
# 4-5. Celery vs ARQ — Integration Patterns
# ═════════════════════════════════════════════════════════════════════════════
"""
THEORY: Celery vs ARQ — A Detailed Comparison

  ┌─────────────────────┬──────────────────────┬──────────────────────┐
  │ Feature             │ Celery               │ ARQ                  │
  ├─────────────────────┼──────────────────────┼──────────────────────┤
  │ Async support       │ Partial (bolt-on)    │ Native async/await   │
  │ Broker              │ Redis, RabbitMQ, SQS │ Redis only           │
  │ Setup complexity    │ Very complex         │ Simple               │
  │ Ecosystem           │ Huge (beat, flower)  │ Small but focused    │
  │ Monitoring          │ Flower (web UI)      │ arq --watch          │
  │ Periodic tasks      │ celery beat          │ cron_jobs parameter  │
  │ Result backend      │ Redis, DB, etc.      │ Redis                │
  │ Learning curve      │ Steep                │ Gentle               │
  │ Best for            │ Large teams, complex │ Modern async apps    │
  └─────────────────────┴──────────────────────┴──────────────────────┘

  CELERY ARCHITECTURE:
    [FastAPI] → sends task → [Redis/RabbitMQ] ← pulls task ← [Celery Worker]
    
    # tasks.py
    from celery import Celery
    celery_app = Celery("tasks", broker="redis://localhost")
    
    @celery_app.task(bind=True, max_retries=3)
    def process_payment(self, order_id: int):
        try:
            # heavy processing
            pass
        except Exception as exc:
            self.retry(exc=exc, countdown=60)  # retry in 60s

    # In FastAPI route:
    from tasks import process_payment
    process_payment.delay(order_id=123)  # non-blocking, returns AsyncResult

  ARQ ARCHITECTURE (RECOMMENDED for FastAPI):
    # worker.py
    import asyncio
    from arq import cron
    from arq.connections import RedisSettings

    async def send_report(ctx, user_id: int):
        '''This runs in the ARQ worker process, not in FastAPI.'''
        await generate_and_email_report(user_id)

    class WorkerSettings:
        functions = [send_report]
        redis_settings = RedisSettings()
        # Cron jobs (like celery beat but simpler):
        cron_jobs = [
            cron(send_daily_digest, hour=8, minute=0)
        ]

    # In FastAPI:
    from arq import create_pool
    redis = await create_pool(RedisSettings())
    await redis.enqueue_job('send_report', user_id=42)
"""


# ═════════════════════════════════════════════════════════════════════════════
# 6. Task Result Tracking & Progress via SSE
# ═════════════════════════════════════════════════════════════════════════════
"""
THEORY: How to Report Task Progress to the Client

  Problem: User uploads a file for processing. Processing takes 2 minutes.
  How does the client know when it's done?

  Solutions (worst to best):
  1. POLLING: Client calls GET /tasks/123/status every 2 seconds (wasteful)
  2. WEBHOOKS: Server calls client's URL when done (requires client to have a server)
  3. SSE: Server pushes progress updates in real-time (best for web apps)
  4. WebSocket: Overkill unless you need bidirectional communication

  Pattern:
    POST /tasks → creates task, returns task_id
    GET /tasks/{id}/progress → SSE stream of progress updates
"""

# Simulated task status store (in prod, use Redis)
_task_store: dict[str, dict] = {}

@app.post("/s6/tasks")
async def create_task(bg: BackgroundTasks):
    task_id = str(uuid.uuid4())[:8]
    _task_store[task_id] = {"status": "pending", "progress": 0}
    bg.add_task(process_task, task_id)
    return {"task_id": task_id, "status_url": f"/s6/tasks/{task_id}/status"}

async def process_task(task_id: str):
    """Simulates a long-running task with progress updates."""
    for i in range(1, 6):
        await asyncio.sleep(0.2)
        _task_store[task_id] = {"status": "processing", "progress": i * 20}
    _task_store[task_id] = {"status": "completed", "progress": 100, "result": "done!"}

@app.get("/s6/tasks/{task_id}/status")
async def get_task_status(task_id: str):
    return _task_store.get(task_id, {"error": "task not found"})


# ═════════════════════════════════════════════════════════════════════════════
# 7. Cron-Style Scheduling with APScheduler
# ═════════════════════════════════════════════════════════════════════════════
"""
THEORY: Periodic Tasks Without Celery Beat

  APScheduler (Advanced Python Scheduler) runs periodic tasks inside your
  FastAPI process. No external worker needed.

  SETUP:
    from apscheduler.schedulers.asyncio import AsyncIOScheduler
    from apscheduler.triggers.cron import CronTrigger

    scheduler = AsyncIOScheduler()

    async def cleanup_expired_tokens():
        '''Runs every hour at minute 0.'''
        await db.execute("DELETE FROM tokens WHERE expires_at < NOW()")

    async def send_daily_digest():
        '''Runs every day at 8:00 AM UTC.'''
        users = await db.fetch_all("SELECT email FROM users WHERE digest=true")
        for user in users:
            await send_email(user.email, build_digest())

    # In your lifespan:
    @asynccontextmanager
    async def lifespan(app):
        scheduler.add_job(cleanup_expired_tokens, CronTrigger(minute=0))
        scheduler.add_job(send_daily_digest, CronTrigger(hour=8, minute=0))
        scheduler.start()
        yield
        scheduler.shutdown()

  IMPORTANT: APScheduler is single-process. If you have 4 workers, the job
  runs 4 times. Use a distributed lock (Redis SETNX) to prevent this.
"""


# ═════════════════════════════════════════════════════════════════════════════
# 8. Idempotency Keys for Safe Retries
# ═════════════════════════════════════════════════════════════════════════════
"""
THEORY: Why Idempotency Keys Exist

  Problem: User clicks "Pay" → network timeout → user clicks "Pay" again.
  Without idempotency: User is charged TWICE.

  Solution: The client generates a unique key (UUID) and sends it with the request.
  The server stores the key and its result. If the same key arrives again,
  the server returns the CACHED result without processing again.

  ┌─────────────────────────────────────────────────────────────┐
  │ Request 1: POST /pay  Idempotency-Key: abc-123             │
  │ → Process payment → Store result for key "abc-123" → 200  │
  │                                                             │
  │ Request 2: POST /pay  Idempotency-Key: abc-123 (retry)     │
  │ → Key exists! → Return stored result → 200 (no charge)    │
  └─────────────────────────────────────────────────────────────┘
"""

# Simulated idempotency store (in prod, use Redis with TTL)
_idempotency_store: dict[str, dict] = {}

@app.post("/s8/payments")
async def create_payment(
    amount: float,
    idempotency_key: Annotated[str | None, Header()] = None,
):
    # 1. Check if we've already processed this key
    if idempotency_key and idempotency_key in _idempotency_store:
        print(f"    [Idempotency] Key '{idempotency_key}' already processed. Returning cached result.")
        return _idempotency_store[idempotency_key]
    
    # 2. Process the payment
    print(f"    [Payment] Processing ${amount}...")
    await asyncio.sleep(0.2)
    result = {"payment_id": str(uuid.uuid4())[:8], "amount": amount, "status": "charged"}
    
    # 3. Store result for this idempotency key
    if idempotency_key:
        _idempotency_store[idempotency_key] = result
    
    return result


# ═════════════════════════════════════════════════════════════════════════════
# SMOKE TESTS
# ═════════════════════════════════════════════════════════════════════════════

async def run_tests():
    section("Smoke Tests")

    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:

        # S2: Cache-Aside
        print("  Cache-Aside Pattern:")
        start = time.perf_counter()
        r1 = await client.get("/s2/users/1")
        t1 = time.perf_counter() - start
        assert r1.status_code == 200
        
        start = time.perf_counter()
        r2 = await client.get("/s2/users/1")
        t2 = time.perf_counter() - start
        
        assert r1.json() == r2.json()
        print(f"  ✓ First request (MISS): {t1:.3f}s | Second (HIT): {t2:.3f}s")

        # Cache invalidation
        await client.put("/s2/users/1?name=AliceUpdated")
        r3 = await client.get("/s2/users/1")
        print(f"  ✓ After invalidation, re-fetched from DB: name={r3.json()['name']}")

        # S3: BackgroundTasks
        print("\n  BackgroundTasks:")
        r = await client.post("/s3/register?email=test@example.com")
        assert r.status_code == 200
        await asyncio.sleep(0.5)
        print("  ✓ Background email task executed after response")

        # S6: Task Progress
        print("\n  Task Progress Tracking:")
        r = await client.post("/s6/tasks")
        task_id = r.json()["task_id"]
        await asyncio.sleep(1.5)
        status_r = await client.get(f"/s6/tasks/{task_id}/status")
        assert status_r.json()["status"] == "completed"
        print(f"  ✓ Task {task_id} completed with progress tracking")

        # S8: Idempotency Keys
        print("\n  Idempotency Keys:")
        key = "pay-abc-123"
        r1 = await client.post("/s8/payments?amount=99.99", headers={"Idempotency-Key": key})
        r2 = await client.post("/s8/payments?amount=99.99", headers={"Idempotency-Key": key})
        assert r1.json()["payment_id"] == r2.json()["payment_id"]
        print(f"  ✓ Same key = same result (no double charge)")
        
        r3 = await client.post("/s8/payments?amount=99.99", headers={"Idempotency-Key": "different-key"})
        assert r3.json()["payment_id"] != r1.json()["payment_id"]
        print(f"  ✓ Different key = new payment processed")


def main():
    print("═" * 60)
    print("  MOD-08: Caching, Background Jobs & Queues")
    print("═" * 60)
    asyncio.run(run_tests())
    print("\n" + "═" * 60)
    print("  MOD-08 Complete! Key takeaways:")
    print("  • Redis: Use redis.asyncio with connection pools. Pipeline for batching.")
    print("  • Cache-Aside: Check cache → miss → DB → cache → return")
    print("  • Cache Invalidation: Delete cache key on writes. Let reads re-populate.")
    print("  • BackgroundTasks: In-process, no retry, no persistence. Use for simple tasks.")
    print("  • ARQ > Celery for modern async apps (native asyncio, simpler config)")
    print("  • APScheduler: In-process cron. Use Redis locks for multi-worker safety.")
    print("  • Idempotency Keys: Prevent double-charges. Store key→result in Redis.")
    print("═" * 60)


if __name__ == "__main__":
    main()
