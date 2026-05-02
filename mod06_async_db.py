"""
══════════════════════════════════════════════════════════════════════════════
MOD-06 · Async Databases & SQLAlchemy 2.0
FastAPI Mastery Curriculum — Intermediate Phase

Topics (8/8 from curriculum):
  1. SQLAlchemy 2.0 async engine, async session
  2. Connection pooling internals and tuning
  3. Declarative models, relationships, lazy vs eager loading
  4. Repository pattern with async sessions
  5. Alembic migrations with async engines
  6. asyncpg directly — raw performance queries
  7. Tortoise ORM as alternative
  8. N+1 problem detection and solutions

Run: .venv/bin/python3 mod06_async_db.py
══════════════════════════════════════════════════════════════════════════════
"""

from __future__ import annotations

import asyncio
import time
from typing import AsyncGenerator, Sequence

from sqlalchemy import Column, ForeignKey, Integer, String, select, event, text
from sqlalchemy.ext.asyncio import (
    AsyncSession,
    async_sessionmaker,
    create_async_engine,
)
from sqlalchemy.orm import declarative_base, relationship, selectinload, joinedload


def section(title: str):
    print(f"\n{'─'*60}\n  {title}\n{'─'*60}")


# ═════════════════════════════════════════════════════════════════════════════
# 1. SQLAlchemy 2.0 Async Engine & Session
# ═════════════════════════════════════════════════════════════════════════════
"""
THEORY: The Architecture of SQLAlchemy's Async Layer

  SQLAlchemy's async support is built on a WRAPPER architecture:

    AsyncEngine  →  wraps  →  Engine  (sync, the real one)
    AsyncSession →  wraps  →  Session (sync, does the actual work)
    
  Under the hood, SQLAlchemy runs every sync operation inside
  `asyncio.get_event_loop().run_in_executor(None, sync_fn)`. This means
  the actual DB calls happen on a threadpool — YOUR code stays non-blocking.

  The async driver (aiosqlite, asyncpg) is what makes the network I/O truly 
  async at the socket level. SQLAlchemy orchestrates everything else.
  
  THREE CRITICAL COMPONENTS:
  ┌──────────────┐     ┌───────────────────┐     ┌─────────────┐
  │ AsyncEngine  │────>│ async_sessionmaker │────>│ AsyncSession│
  │ (conn pool)  │     │ (session factory)  │     │ (unit of    │
  │              │     │                    │     │  work)      │
  └──────────────┘     └───────────────────┘     └─────────────┘
"""

# We use SQLite for the demo, but in prod you use asyncpg (Postgres)
# e.g., "postgresql+asyncpg://user:pass@localhost/db"
DATABASE_URL = "sqlite+aiosqlite:///:memory:"

engine = create_async_engine(
    DATABASE_URL,
    echo=False,       # Set True to see every SQL statement (invaluable for debugging)
    # pool_size=5,     # Number of persistent connections in the pool (Postgres only)
    # max_overflow=10, # How many extra connections beyond pool_size are allowed
    # pool_timeout=30, # Seconds to wait for a connection before raising an error
    # pool_recycle=1800,# Kill and recreate connections older than 30 minutes
    # pool_pre_ping=True, # Send a "SELECT 1" before reusing a connection to check if it's alive
)


# ═════════════════════════════════════════════════════════════════════════════
# 2. Connection Pooling Internals & Tuning
# ═════════════════════════════════════════════════════════════════════════════
"""
THEORY: Connection Pooling — What Happens Inside the Engine

  Creating a TCP connection to a database is EXPENSIVE:
    1. DNS lookup                                    ~1ms
    2. TCP 3-way handshake (SYN → SYN-ACK → ACK)   ~0.5ms (same datacenter)
    3. TLS handshake (if using SSL)                  ~3ms
    4. Postgres AUTH (password exchange)              ~2ms
    ─────────────────────────────────────────────────
    TOTAL:                                           ~6.5ms PER CONNECTION

  If you open a new connection for every query, and you do 1000 queries/sec,
  you're wasting 6.5 SECONDS every second just on connection setup.
  
  Solution: Connection Pool
  ┌─── SQLAlchemy Pool ──────────────────────────────────────┐
  │                                                          │
  │   pool_size=5 means 5 connections are ALWAYS open.       │
  │   When a Session needs a connection:                     │
  │     1. Pool gives it a pre-opened connection             │
  │     2. Session uses it for queries                       │
  │     3. Session RETURNS it to the pool (not closed!)      │
  │                                                          │
  │   max_overflow=10 means up to 15 total connections       │
  │   (5 base + 10 overflow) can exist during traffic spikes.│
  │   Overflow connections ARE closed after use.             │
  │                                                          │
  │   pool_pre_ping=True sends a cheap "SELECT 1" before    │
  │   lending a connection to check if it's still alive.     │
  │   Without this, stale connections cause random crashes.  │
  │                                                          │
  │   pool_recycle=1800 kills connections older than 30min.  │
  │   This prevents cloud load balancers from dropping idle  │
  │   connections without SQLAlchemy knowing.                │
  │                                                          │
  └──────────────────────────────────────────────────────────┘

  PRODUCTION RULE: For a FastAPI app with 4 Uvicorn workers, each worker has
  its OWN pool. So pool_size=5 × 4 workers = 20 connections to Postgres.
  Your Postgres max_connections default is 100. Plan accordingly.
"""

# expire_on_commit=False is CRITICAL in async code.
# Without it, after commit(), SQLAlchemy tries to "refresh" every object
# by hitting the DB — but the session may be closed, causing DetachedInstanceError.
async_session_factory = async_sessionmaker(
    engine, expire_on_commit=False, class_=AsyncSession
)

Base = declarative_base()


# ═════════════════════════════════════════════════════════════════════════════
# 3. Declarative Models, Relationships, Lazy vs Eager Loading
# ═════════════════════════════════════════════════════════════════════════════
"""
THEORY: The Two Loading Strategies

  LAZY LOADING (default):
    user = await session.get(User, 1)
    # user.items is NOT loaded yet (it's a "lazy" placeholder)
    # Accessing user.items triggers ANOTHER DB query automatically...
    # ...BUT in async code, this EXPLODES with MissingGreenlet error
    # because lazy loading is synchronous and can't run on the async event loop.

  EAGER LOADING:
    selectinload(User.items)  →  Fires a 2nd query: SELECT * FROM items WHERE owner_id IN (...)
    joinedload(User.items)    →  Uses a single JOIN: SELECT ... FROM users JOIN items ON ...
    
    Use selectinload for one-to-many (avoids row duplication).
    Use joinedload for many-to-one or one-to-one.
"""

class User(Base):
    __tablename__ = "users"

    id    = Column(Integer, primary_key=True, index=True)
    name  = Column(String, nullable=False)
    email = Column(String, unique=True, index=True, nullable=False)

    # One user → many items. If user is deleted, cascade deletes all items too.
    items = relationship("Item", back_populates="owner", cascade="all, delete-orphan")

    def __repr__(self) -> str:
        return f"<User(id={self.id}, name={self.name})>"


class Item(Base):
    __tablename__ = "items"

    id       = Column(Integer, primary_key=True, index=True)
    title    = Column(String, index=True, nullable=False)
    owner_id = Column(Integer, ForeignKey("users.id"), nullable=False)

    # Many items → one user
    owner = relationship("User", back_populates="items")

    def __repr__(self) -> str:
        return f"<Item(id={self.id}, title={self.title})>"


# ═════════════════════════════════════════════════════════════════════════════
# 4. Repository Pattern with Async Sessions
# ═════════════════════════════════════════════════════════════════════════════
"""
THEORY: Why a Repository?

  WITHOUT Repository:
    @app.get("/users/{id}")
    async def get_user(id: int, db: AsyncSession = Depends(get_db)):
        stmt = select(User).where(User.id == id).options(selectinload(User.items))
        result = await db.execute(stmt)
        user = result.scalar_one_or_none()
        ...

  The route handler is now coupled to SQLAlchemy's API. If you switch to MongoDB,
  you rewrite EVERY route. And your tests need a real database.

  WITH Repository:
    @app.get("/users/{id}")
    async def get_user(id: int, repo: UserRepo):
        user = await repo.get_with_items(id)
        ...

  Now the route doesn't know if data comes from Postgres, MongoDB, or a dictionary.
  In tests, you swap in InMemoryUserRepository. No DB needed.
"""

class UserRepository:
    """
    Encapsulates ALL database operations for the User aggregate.
    The route handler never sees SQLAlchemy — it only calls repository methods.
    """
    def __init__(self, session: AsyncSession):
        self.session = session

    async def create(self, name: str, email: str) -> User:
        user = User(name=name, email=email)
        self.session.add(user)
        await self.session.flush()     # flush = send INSERT to DB, get ID back, but DON'T commit
        await self.session.refresh(user)
        return user

    async def get_by_id(self, user_id: int) -> User | None:
        """Simple fetch by primary key."""
        stmt = select(User).where(User.id == user_id)
        result = await self.session.execute(stmt)
        return result.scalar_one_or_none()

    async def get_by_email(self, email: str) -> User | None:
        stmt = select(User).where(User.email == email)
        result = await self.session.execute(stmt)
        return result.scalar_one_or_none()

    async def get_with_items(self, user_id: int) -> User | None:
        """
        Eager loads items using selectinload.
        This fires exactly 2 queries:
          1. SELECT * FROM users WHERE id = ?
          2. SELECT * FROM items WHERE owner_id IN (?)
        """
        stmt = (
            select(User)
            .where(User.id == user_id)
            .options(selectinload(User.items))
        )
        result = await self.session.execute(stmt)
        return result.scalar_one_or_none()

    async def list_all(self, skip: int = 0, limit: int = 100) -> Sequence[User]:
        stmt = select(User).offset(skip).limit(limit)
        result = await self.session.execute(stmt)
        return result.scalars().all()

    async def add_item(self, title: str, owner_id: int) -> Item:
        item = Item(title=title, owner_id=owner_id)
        self.session.add(item)
        await self.session.flush()
        await self.session.refresh(item)
        return item

    async def commit(self):
        """Explicitly commit the transaction. The caller controls when to commit."""
        await self.session.commit()


# ═════════════════════════════════════════════════════════════════════════════
# 5. Alembic Migrations with Async Engines
# ═════════════════════════════════════════════════════════════════════════════
"""
THEORY: Why Alembic?

  In development, you can do `Base.metadata.create_all()` to create tables.
  But in production, this is DANGEROUS:
    - It won't ALTER existing tables (add columns, change types)
    - It won't DROP anything
    - It doesn't version-control your schema

  Alembic is the migration tool for SQLAlchemy. It generates migration scripts
  by comparing your Python models to the actual database schema.

  SETUP (one-time):
    # Initialize Alembic with async template
    alembic init -t async migrations
    
    # Edit alembic.ini:
    sqlalchemy.url = postgresql+asyncpg://user:pass@localhost/db
    
    # Edit migrations/env.py:
    from app.models.base import Base
    target_metadata = Base.metadata

  DAILY WORKFLOW:
    # Auto-generate a migration after changing a model
    alembic revision --autogenerate -m "add email column to users"
    
    # Apply the migration
    alembic upgrade head
    
    # Rollback one step
    alembic downgrade -1
    
    # Show current revision
    alembic current
    
    # Show migration history
    alembic history

  CRITICAL RULE: ALWAYS review auto-generated migrations before applying.
  Alembic can misinterpret renames as drop+create (data loss!).
"""


# ═════════════════════════════════════════════════════════════════════════════
# 6. asyncpg Directly — Raw Performance Queries
# ═════════════════════════════════════════════════════════════════════════════
"""
THEORY: When to Bypass the ORM

  SQLAlchemy ORM adds overhead:
    - Python object creation for every row
    - Identity map lookups
    - Relationship tracking
    
  For bulk inserts (millions of rows) or high-frequency reads (10K+ QPS),
  using asyncpg directly can be 5-10x faster.

  asyncpg features:
    - Uses PostgreSQL's binary protocol (faster than text protocol)
    - copy_records_to_table: bulk insert using Postgres COPY command (fastest possible)
    - Prepared statements: parse SQL once, reuse N times
    - Connection pooling built-in via asyncpg.create_pool()
    
  Example:
    import asyncpg

    pool = await asyncpg.create_pool(
        'postgresql://user:pass@localhost/db',
        min_size=5, max_size=20
    )

    async with pool.acquire() as conn:
        # Parameterized query (safe from SQL injection, uses $1, $2, ...)
        rows = await conn.fetch("SELECT id, name FROM users WHERE id > $1", 0)
        
        # Prepared statement (parsed once, executed many times)
        stmt = await conn.prepare("SELECT id, name FROM users WHERE id = $1")
        user = await stmt.fetchrow(42)
        
        # Bulk insert using COPY (fastest possible insert method in Postgres)
        await conn.copy_records_to_table(
            'users', records=[(1, 'Alice'), (2, 'Bob')], columns=['id', 'name']
        )
    
    await pool.close()
"""


# ═════════════════════════════════════════════════════════════════════════════
# 7. Tortoise ORM as Alternative
# ═════════════════════════════════════════════════════════════════════════════
"""
THEORY: When to Choose Tortoise ORM over SQLAlchemy

  Tortoise ORM is a Python async ORM inspired by Django's ORM.
  
  ┌─────────────────────┬──────────────────────┬──────────────────────┐
  │ Feature             │ SQLAlchemy 2.0       │ Tortoise ORM         │
  ├─────────────────────┼──────────────────────┼──────────────────────┤
  │ Async support       │ Added in 1.4/2.0     │ Built from scratch   │
  │ Learning curve      │ Steep (very powerful)│ Gentle (Django-like) │
  │ Community           │ Massive, mature      │ Smaller but growing  │
  │ Raw SQL access      │ Excellent            │ Limited              │
  │ Identity Map        │ Yes (tracks objects) │ No                   │
  │ Migration tool      │ Alembic (excellent)  │ Aerich (basic)       │
  │ Enterprise adoption │ Industry standard    │ Less common          │
  │ Performance         │ Good (with asyncpg)  │ Good                 │
  └─────────────────────┴──────────────────────┴──────────────────────┘

  Example Tortoise model:
    from tortoise import fields, models

    class User(models.Model):
        id = fields.IntField(pk=True)
        name = fields.CharField(max_length=255)
        email = fields.CharField(max_length=255, unique=True)
        items = fields.ReverseRelation["Item"]

        class Meta:
            table = "users"

  RECOMMENDATION: Use SQLAlchemy for production systems. It's the industry 
  standard and its async support is now fully mature. Use Tortoise for 
  prototyping or if your team comes from a Django background.
"""


# ═════════════════════════════════════════════════════════════════════════════
# 8. N+1 Problem Detection & Solutions
# ═════════════════════════════════════════════════════════════════════════════
"""
THEORY: The N+1 Problem (The Most Common Performance Bug in ORMs)

  You want to list 10 users and their items. Without eager loading:
  
    Query 1: SELECT * FROM users LIMIT 10;                    ← 1 query
    Query 2: SELECT * FROM items WHERE owner_id = 1;          ← triggered by user.items
    Query 3: SELECT * FROM items WHERE owner_id = 2;          ← triggered by user.items
    ...
    Query 11: SELECT * FROM items WHERE owner_id = 10;        ← triggered by user.items
    ─────────────────────────────────────────────────────────────
    TOTAL: 11 queries (1 + N, where N = number of users)

  With 1000 users, that's 1001 queries. Your API takes 5 seconds instead of 50ms.

  SOLUTIONS:
  
  1. selectinload (BEST for one-to-many):
     Query 1: SELECT * FROM users LIMIT 10;
     Query 2: SELECT * FROM items WHERE owner_id IN (1, 2, 3, ..., 10);
     TOTAL: 2 queries. Always.

  2. joinedload (BEST for many-to-one):
     Query 1: SELECT users.*, items.* FROM users LEFT JOIN items ON ...
     TOTAL: 1 query. But beware of row duplication with one-to-many.

  3. subqueryload:
     Similar to selectinload but uses a subquery instead of IN clause.
     Useful when the parent query is complex.

  DETECTION:
    - Set echo=True on the engine during development
    - Use SQLAlchemy events to count queries per request
    - Use the sqltap library for profiling
"""

# Query counter for N+1 detection
_query_count = 0

def _count_queries(conn, cursor, statement, parameters, context, executemany):
    global _query_count
    _query_count += 1

# Register the event listener on the sync engine inside the async engine
event.listen(engine.sync_engine, "before_cursor_execute", _count_queries)


# ═════════════════════════════════════════════════════════════════════════════
# DEMO EXECUTION
# ═════════════════════════════════════════════════════════════════════════════

async def setup_db():
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.drop_all)
        await conn.run_sync(Base.metadata.create_all)

async def run_demo():
    global _query_count
    await setup_db()

    # ── Section 1-2: Engine & Session lifecycle ────────────────────────────
    section("1-2. Async Engine & Session Lifecycle")
    print(f"  Engine type: {type(engine).__name__}")
    print(f"  Pool class: {engine.pool.__class__.__name__}")
    print(f"  Database URL: {DATABASE_URL}")
    print(f"  expire_on_commit=False → prevents DetachedInstanceError in async code")

    # ── Section 3-4: Models, Relationships, Repository ─────────────────────
    section("3-4. Repository Pattern + Relationships")
    
    async with async_session_factory() as session:
        repo = UserRepository(session)

        alice = await repo.create(name="Alice", email="alice@example.com")
        bob   = await repo.create(name="Bob", email="bob@example.com")
        
        await repo.add_item("Mastering FastAPI", alice.id)
        await repo.add_item("Async Postgres Guide", alice.id)
        await repo.add_item("Python Internals", bob.id)
        await repo.commit()

        print(f"  Created users: {alice}, {bob}")

        # Fetch without items
        fetched = await repo.get_by_email("alice@example.com")
        print(f"  Fetched by email: {fetched}")

        # Fetch WITH items (eager loading via selectinload)
        user_with_items = await repo.get_with_items(alice.id)
        print(f"  Alice's items (eager-loaded): {user_with_items.items}")

        # List all users
        all_users = await repo.list_all()
        print(f"  All users: {all_users}")

    # ── Section 8: N+1 Problem Detection ────────────────────────────────────
    section("8. N+1 Problem Detection")
    
    # BAD: Without eager loading (would cause N+1 in a real scenario)
    _query_count = 0
    async with async_session_factory() as session:
        repo = UserRepository(session)
        users = await repo.list_all()
        queries_without_items = _query_count
        print(f"  Fetching {len(users)} users without items: {queries_without_items} queries")
    
    # GOOD: With eager loading
    _query_count = 0
    async with async_session_factory() as session:
        repo = UserRepository(session)
        user = await repo.get_with_items(1)
        queries_with_eager = _query_count
        print(f"  Fetching 1 user WITH items (selectinload): {queries_with_eager} queries")
        print(f"  Items loaded without extra queries: {[i.title for i in user.items]}")
    
    print("\n  KEY INSIGHT: selectinload reduces N+1 to exactly 2 queries regardless of")
    print("  how many related objects exist. Always use it for one-to-many in async code.")

    # ── Section 5: Alembic ──────────────────────────────────────────────────
    section("5. Alembic Migrations (Reference)")
    print("  Setup:  alembic init -t async migrations")
    print("  Create: alembic revision --autogenerate -m 'add column'")
    print("  Apply:  alembic upgrade head")
    print("  Undo:   alembic downgrade -1")
    print("  RULE:   ALWAYS review auto-generated migrations before applying!")

    # ── Section 6: asyncpg ──────────────────────────────────────────────────
    section("6. asyncpg Raw Performance (Postgres Only)")
    print("  Use asyncpg directly for:")
    print("    • Bulk inserts (COPY command): 100x faster than ORM inserts")
    print("    • High-frequency reads (>10K QPS)")
    print("    • Prepared statements (parse SQL once, execute N times)")
    print("  Keep SQLAlchemy for everything else.")

    # ── Section 7: Tortoise ORM ─────────────────────────────────────────────
    section("7. Tortoise ORM Comparison")
    print("  Tortoise: Django-like async ORM. Good for prototyping.")
    print("  SQLAlchemy: Industry standard. Use for production.")
    print("  See the THEORY block in the source code for a detailed comparison table.")

    await engine.dispose()


def main():
    print("═" * 60)
    print("  MOD-06: Async Databases & SQLAlchemy 2.0")
    print("═" * 60)
    asyncio.run(run_demo())
    print("\n" + "═" * 60)
    print("  MOD-06 Complete! Key takeaways:")
    print("  • AsyncEngine wraps sync Engine; real async I/O comes from the driver")
    print("  • expire_on_commit=False prevents DetachedInstanceError in async")
    print("  • Connection pool: pool_size × workers = total connections to DB")
    print("  • Repository pattern decouples routes from SQLAlchemy")
    print("  • selectinload for 1-to-many, joinedload for many-to-1")
    print("  • N+1 detection: use echo=True or event listeners to count queries")
    print("  • Alembic for migrations, asyncpg for raw performance")
    print("═" * 60)


if __name__ == "__main__":
    main()
"""
"""
