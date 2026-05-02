"""
══════════════════════════════════════════════════════════════════════════════
MOD-11 · Hexagonal Architecture Transformation
FastAPI Mastery Curriculum — God Level Phase

Topics (8/8 from curriculum):
  1. Hexagonal Architecture: core concepts & mental model
  2. Domain layer — pure Python, zero framework deps
  3. Application layer — use cases / command handlers
  4. Ports — abstract interfaces (ABC / Protocol)
  5. Adapters — FastAPI as HTTP adapter, SQLAlchemy as DB adapter
  6. Dependency inversion: wiring it all together
  7. DDD: Aggregates, Value Objects, Domain Events
  8. Testing: domain logic isolated from infrastructure

Run: .venv/bin/python3 mod11_hexagonal_architecture.py
══════════════════════════════════════════════════════════════════════════════
"""

from __future__ import annotations

import asyncio
from abc import ABC, abstractmethod
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Annotated, Protocol, runtime_checkable

import httpx
from fastapi import Depends, FastAPI, HTTPException


def section(title: str):
    print(f"\n{'─'*60}\n  {title}\n{'─'*60}")


# ═════════════════════════════════════════════════════════════════════════════
# 1. Hexagonal Architecture: Core Concepts & Mental Model
# ═════════════════════════════════════════════════════════════════════════════
"""
THEORY: The Mental Model

  Traditional Layered Architecture (what most tutorials teach):
    
    [HTTP Router] → [Service Layer] → [Database Layer]
    
    Problem: The Service Layer IMPORTS SQLAlchemy. It's coupled to the DB.
    If you want to switch to MongoDB, you rewrite the Service Layer.
    If you want to test without a DB, you need complex mocking.

  Hexagonal Architecture (Ports & Adapters):

    ┌─────────────────────────────────────────────────────────────────┐
    │                    OUTER HEXAGON (Adapters)                    │
    │                                                                 │
    │  ┌──────────────┐                        ┌──────────────────┐  │
    │  │ FastAPI       │    ┌───────────────┐   │ SQLAlchemy Repo  │  │
    │  │ HTTP Adapter  │───>│               │<──│ (DB Adapter)     │  │
    │  │ (Primary /    │    │  APPLICATION  │   │ (Secondary /     │  │
    │  │  Driving)     │    │    LAYER      │   │  Driven)         │  │
    │  └──────────────┘    │               │   └──────────────────┘  │
    │                       │  Use Cases    │                         │
    │  ┌──────────────┐    │  orchestrate  │   ┌──────────────────┐  │
    │  │ Typer CLI     │───>│  Domain logic │<──│ SMTP Email       │  │
    │  │ (Primary)     │    │  via PORTS    │   │ (Secondary)      │  │
    │  └──────────────┘    │               │   └──────────────────┘  │
    │                       │  ┌─────────┐  │                         │
    │                       │  │ DOMAIN  │  │   ┌──────────────────┐  │
    │                       │  │ (pure   │  │<──│ Redis Cache      │  │
    │                       │  │ Python) │  │   │ (Secondary)      │  │
    │                       │  └─────────┘  │   └──────────────────┘  │
    │                       └───────────────┘                         │
    └─────────────────────────────────────────────────────────────────┘

  KEY RULES:
  1. Dependencies point INWARD. Domain depends on NOTHING.
  2. The Domain Layer is pure Python — no FastAPI, no SQLAlchemy, no Redis.
  3. The Application Layer depends on Ports (interfaces), not Adapters (implementations).
  4. Primary Adapters CALL the Application Layer (HTTP router, CLI).
  5. Secondary Adapters ARE CALLED BY the Application Layer (DB, Email, Cache).
  6. Adapters implement Port interfaces (dependency inversion).
"""


# ═════════════════════════════════════════════════════════════════════════════
# 2. DOMAIN LAYER — Pure Python, Zero Framework Dependencies
# ═════════════════════════════════════════════════════════════════════════════
"""
THEORY: The Domain is the Heart of Your Business

  The Domain Layer contains:
  - Value Objects: Immutable. Compared by value (e.g., Money, Email, Address).
  - Entities: Mutable. Compared by identity/ID (e.g., User, Order).
  - Aggregates: A cluster of entities with one root entity that controls access.
  - Domain Events: Records of things that happened (e.g., OrderPlaced, PaymentFailed).
  - Domain Exceptions: Business rule violations (e.g., InsufficientFunds).

  CRITICAL: The Domain imports NOTHING from outside. Not FastAPI. Not SQLAlchemy.
  If you see `from fastapi import ...` in a domain file, the architecture is broken.
"""

# ── Domain Exceptions ──────────────────────────────────────────────────────
class DomainError(Exception):
    """Base exception for all domain errors."""
    pass

class InsufficientFundsError(DomainError):
    def __init__(self, account_id: str, requested: float, available: float):
        self.account_id = account_id
        self.requested = requested
        self.available = available
        super().__init__(f"Account {account_id}: requested {requested}, available {available}")

class CurrencyMismatchError(DomainError):
    pass

class AccountNotFoundError(DomainError):
    def __init__(self, account_id: str):
        self.account_id = account_id
        super().__init__(f"Account {account_id} not found")


# ── Value Objects ──────────────────────────────────────────────────────────
@dataclass(frozen=True)
class Money:
    """
    Immutable Value Object. Two Money objects with the same amount and currency
    are considered equal, regardless of where they came from.
    
    frozen=True makes it immutable (raises FrozenInstanceError on mutation).
    """
    amount: float
    currency: str

    def __post_init__(self):
        if self.amount < 0:
            raise ValueError("Money cannot be negative")
        if len(self.currency) != 3:
            raise ValueError("Currency must be a 3-letter ISO code")

    def __add__(self, other: Money) -> Money:
        if self.currency != other.currency:
            raise CurrencyMismatchError(f"Cannot add {self.currency} and {other.currency}")
        return Money(round(self.amount + other.amount, 2), self.currency)

    def __sub__(self, other: Money) -> Money:
        if self.currency != other.currency:
            raise CurrencyMismatchError(f"Cannot subtract {self.currency} from {other.currency}")
        return Money(round(self.amount - other.amount, 2), self.currency)

    def __gt__(self, other: Money) -> bool:
        if self.currency != other.currency:
            raise CurrencyMismatchError("Cannot compare different currencies")
        return self.amount > other.amount


# ── Domain Events ──────────────────────────────────────────────────────────
@dataclass(frozen=True)
class DomainEvent:
    """Base class for all domain events. Events are immutable records."""
    occurred_at: datetime = field(default_factory=lambda: datetime.now(timezone.utc))

@dataclass(frozen=True)
class FundsDeposited(DomainEvent):
    account_id: str = ""
    amount: Money = field(default_factory=lambda: Money(0, "USD"))

@dataclass(frozen=True)
class FundsWithdrawn(DomainEvent):
    account_id: str = ""
    amount: Money = field(default_factory=lambda: Money(0, "USD"))

@dataclass(frozen=True)
class FundsTransferred(DomainEvent):
    source_id: str = ""
    target_id: str = ""
    amount: Money = field(default_factory=lambda: Money(0, "USD"))


# ═════════════════════════════════════════════════════════════════════════════
# 7. DDD: Aggregates
# ═════════════════════════════════════════════════════════════════════════════
"""
THEORY: What is an Aggregate?

  An Aggregate is a cluster of domain objects that are treated as a single unit
  for data changes. The Aggregate Root is the entry point.

  Rules:
  1. External objects can only reference the Aggregate Root (not internal entities)
  2. Only the Aggregate Root can modify its internal state
  3. One transaction = one Aggregate (don't update two aggregates in one transaction)
  4. The Aggregate records Domain Events that happened to it
"""

class Account:
    """
    Aggregate Root for the banking domain.
    All state changes go through this class's methods.
    External code NEVER directly modifies balance.
    """
    def __init__(self, account_id: str, balance: Money):
        self.id = account_id
        self.balance = balance
        self._domain_events: list[DomainEvent] = []

    def deposit(self, amount: Money) -> None:
        """Business rule: deposits are always allowed (as long as currency matches)."""
        self.balance = self.balance + amount
        self._domain_events.append(FundsDeposited(account_id=self.id, amount=amount))

    def withdraw(self, amount: Money) -> None:
        """Business rule: cannot withdraw more than available balance."""
        if amount > self.balance:
            raise InsufficientFundsError(self.id, amount.amount, self.balance.amount)
        self.balance = self.balance - amount
        self._domain_events.append(FundsWithdrawn(account_id=self.id, amount=amount))

    def collect_events(self) -> list[DomainEvent]:
        """Pop all pending domain events (consumed by the Application Layer)."""
        events = self._domain_events.copy()
        self._domain_events.clear()
        return events

    def __repr__(self) -> str:
        return f"Account(id={self.id}, balance={self.balance})"


# ═════════════════════════════════════════════════════════════════════════════
# 4. PORTS — Abstract Interfaces (ABC vs Protocol)
# ═════════════════════════════════════════════════════════════════════════════
"""
THEORY: ABC vs Protocol — When to Use Each

  ABC (Abstract Base Class):
    - Explicit inheritance: class MyRepo(AccountRepository)
    - Runtime check: isinstance(repo, AccountRepository) works
    - Forces implementation: raises TypeError if you forget a method
    - Use when: You want a strict contract and runtime validation

  Protocol (Structural typing):
    - No inheritance needed: just implement the methods
    - Duck typing: "if it walks like a duck..."
    - More Pythonic, less boilerplate
    - Use when: You want flexibility and don't need isinstance checks

  For Hexagonal Architecture, BOTH work. We'll show both approaches.
"""

# ── Using ABC (Nominal typing — explicit contract) ─────────────────────────
class AccountRepository(ABC):
    """
    Secondary Port: Defines HOW the Application Layer accesses persistence.
    The Application Layer depends on THIS interface, not on SQLAlchemy.
    """
    @abstractmethod
    async def get_by_id(self, account_id: str) -> Account | None: ...

    @abstractmethod
    async def save(self, account: Account) -> None: ...


# ── Using Protocol (Structural typing — duck typing) ──────────────────────
@runtime_checkable
class EventPublisher(Protocol):
    """
    Secondary Port using Protocol. Any class with a `publish` method
    satisfies this interface — no inheritance needed.
    """
    async def publish(self, events: list[DomainEvent]) -> None: ...


# ═════════════════════════════════════════════════════════════════════════════
# 3. APPLICATION LAYER — Use Cases / Command Handlers
# ═════════════════════════════════════════════════════════════════════════════
"""
THEORY: Use Cases Orchestrate Domain Logic Through Ports

  A Use Case:
  1. Receives input (primitive types or DTOs — NOT HTTP objects)
  2. Fetches domain objects via Ports
  3. Calls domain methods (business logic lives in the Domain, NOT here)
  4. Saves results via Ports
  5. Publishes domain events via Ports

  A Use Case does NOT:
  - Import FastAPI or SQLAlchemy
  - Return HTTP responses or status codes
  - Handle serialization (that's the Adapter's job)
"""

@dataclass(frozen=True)
class TransferCommand:
    """Command DTO — input to the Use Case. Pure data, no behavior."""
    source_id: str
    target_id: str
    amount: float
    currency: str


class TransferMoneyUseCase:
    """
    Application Service / Use Case / Interactor.
    Depends on Ports (interfaces), not Adapters (implementations).
    """
    def __init__(self, repo: AccountRepository, publisher: EventPublisher):
        self.repo = repo
        self.publisher = publisher

    async def execute(self, cmd: TransferCommand) -> None:
        # 1. Load aggregates via Port
        source = await self.repo.get_by_id(cmd.source_id)
        if not source:
            raise AccountNotFoundError(cmd.source_id)

        target = await self.repo.get_by_id(cmd.target_id)
        if not target:
            raise AccountNotFoundError(cmd.target_id)

        # 2. Execute domain logic (business rules enforced by the Aggregate)
        amount = Money(cmd.amount, cmd.currency)
        source.withdraw(amount)   # Raises InsufficientFundsError if balance < amount
        target.deposit(amount)

        # 3. Persist via Port
        await self.repo.save(source)
        await self.repo.save(target)

        # 4. Collect and publish domain events
        events = source.collect_events() + target.collect_events()
        events.append(FundsTransferred(source_id=cmd.source_id, target_id=cmd.target_id, amount=amount))
        await self.publisher.publish(events)

        print(f"  [UseCase] Transferred {amount.amount} {amount.currency}: {cmd.source_id} → {cmd.target_id}")


# ═════════════════════════════════════════════════════════════════════════════
# 5. ADAPTERS — FastAPI as HTTP Adapter, In-Memory as DB Adapter
# ═════════════════════════════════════════════════════════════════════════════

# ── Secondary Adapter: In-Memory Repository ───────────────────────────────
class InMemoryAccountRepository(AccountRepository):
    """
    Implements the AccountRepository Port using a Python dictionary.
    In production, this would be SQLAlchemyAccountRepository.
    """
    def __init__(self):
        self._store: dict[str, Account] = {}

    async def get_by_id(self, account_id: str) -> Account | None:
        return self._store.get(account_id)

    async def save(self, account: Account) -> None:
        self._store[account.id] = account


# ── Secondary Adapter: Console Event Publisher ────────────────────────────
class ConsoleEventPublisher:
    """
    Implements EventPublisher Protocol (note: no inheritance needed!).
    In production, this would be KafkaEventPublisher or RedisEventPublisher.
    """
    async def publish(self, events: list[DomainEvent]) -> None:
        for event in events:
            print(f"  [EventBus] {event.__class__.__name__}: {event}")


# ── Primary Adapter: FastAPI HTTP Router ──────────────────────────────────
app = FastAPI(title="MOD-11: Hexagonal Architecture")

# ═════════════════════════════════════════════════════════════════════════════
# 6. Dependency Inversion — Wiring It All Together
# ═════════════════════════════════════════════════════════════════════════════
"""
THEORY: The Bootstrap / Composition Root

  The Composition Root is the ONE place where you wire concrete adapters to ports.
  In FastAPI, this is your dependency injection setup.

  In a larger app, you'd use a DI container (e.g., dependency-injector library):
    
    class Container:
        config = providers.Configuration()
        
        db_session = providers.Resource(get_async_session)
        account_repo = providers.Factory(SQLAlchemyAccountRepository, session=db_session)
        event_publisher = providers.Singleton(KafkaEventPublisher, config.kafka_url)
        transfer_use_case = providers.Factory(
            TransferMoneyUseCase,
            repo=account_repo,
            publisher=event_publisher,
        )
"""

_repo = InMemoryAccountRepository()
_publisher = ConsoleEventPublisher()

# Verify Protocol compliance at runtime
assert isinstance(_publisher, EventPublisher), "ConsoleEventPublisher doesn't satisfy EventPublisher Protocol!"

def get_repo() -> AccountRepository:
    return _repo

def get_publisher() -> EventPublisher:
    return _publisher

def get_transfer_use_case(
    repo: Annotated[AccountRepository, Depends(get_repo)],
    publisher: Annotated[EventPublisher, Depends(get_publisher)],
) -> TransferMoneyUseCase:
    return TransferMoneyUseCase(repo, publisher)


@app.post("/api/transfer")
async def transfer_endpoint(
    source_id: str,
    target_id: str,
    amount: float,
    currency: str = "USD",
    use_case: TransferMoneyUseCase = Depends(get_transfer_use_case),
):
    """
    Primary Adapter: Translates HTTP → Use Case.
    This adapter's ONLY job: parse HTTP, call use case, translate exceptions to HTTP status codes.
    """
    try:
        cmd = TransferCommand(source_id, target_id, amount, currency)
        await use_case.execute(cmd)
        return {"status": "success"}
    except AccountNotFoundError as e:
        raise HTTPException(status_code=404, detail=str(e))
    except InsufficientFundsError as e:
        raise HTTPException(status_code=400, detail=str(e))
    except CurrencyMismatchError as e:
        raise HTTPException(status_code=400, detail=str(e))


@app.get("/api/accounts/{account_id}")
async def get_account(account_id: str, repo: AccountRepository = Depends(get_repo)):
    account = await repo.get_by_id(account_id)
    if not account:
        raise HTTPException(status_code=404, detail="Account not found")
    return {"id": account.id, "balance": account.balance.amount, "currency": account.balance.currency}


# ═════════════════════════════════════════════════════════════════════════════
# 8. Testing: Domain Logic Isolated from Infrastructure
# ═════════════════════════════════════════════════════════════════════════════

async def run_all_demos():
    section("1. Mental Model: Dependency Direction")
    print("  Domain (center)   ← depends on NOTHING")
    print("  Application Layer ← depends on Domain + Ports (interfaces)")
    print("  Adapters (outer)  ← depends on Application + Domain + implements Ports")
    print("  FastAPI/SQLAlchemy are OUTER SHELL. Business logic is INNER CORE.")

    # ── Seed data ──────────────────────────────────────────────────────────
    section("2-7. Domain Layer + Aggregates + Events (Live Demo)")
    await _repo.save(Account("ACC1", Money(500.00, "USD")))
    await _repo.save(Account("ACC2", Money(100.00, "USD")))

    acc1 = await _repo.get_by_id("ACC1")
    acc2 = await _repo.get_by_id("ACC2")
    print(f"  Initial: {acc1}, {acc2}")

    # ── Test Use Case directly (no HTTP, no FastAPI) ────────────────────
    section("8. Testing Domain Logic WITHOUT Infrastructure")

    print("  TEST 1: Valid transfer (pure domain test, no HTTP)")
    use_case = TransferMoneyUseCase(_repo, _publisher)
    await use_case.execute(TransferCommand("ACC1", "ACC2", 150.00, "USD"))
    
    acc1 = await _repo.get_by_id("ACC1")
    acc2 = await _repo.get_by_id("ACC2")
    print(f"  After transfer: {acc1}, {acc2}")
    assert acc1.balance.amount == 350.0
    assert acc2.balance.amount == 250.0
    print("  ✓ Balances correct")

    print("\n  TEST 2: Insufficient funds (domain rejects the operation)")
    try:
        await use_case.execute(TransferCommand("ACC1", "ACC2", 9999.0, "USD"))
        assert False, "Should have raised"
    except InsufficientFundsError as e:
        print(f"  ✓ Domain rejected: {e}")

    print("\n  TEST 3: Account not found")
    try:
        await use_case.execute(TransferCommand("FAKE", "ACC2", 10.0, "USD"))
        assert False, "Should have raised"
    except AccountNotFoundError as e:
        print(f"  ✓ Domain rejected: {e}")

    print("\n  TEST 4: Value Object immutability")
    m = Money(100, "USD")
    try:
        m.amount = 999  # type: ignore
        assert False, "Should have raised FrozenInstanceError"
    except AttributeError:
        print("  ✓ Money is frozen (immutable) — cannot mutate")

    print("\n  TEST 5: Protocol compliance (structural typing)")
    print(f"  ConsoleEventPublisher satisfies EventPublisher Protocol: {isinstance(_publisher, EventPublisher)}")
    print("  ✓ No inheritance needed — just implement the methods")

    # ── Test via HTTP adapter ──────────────────────────────────────────────
    section("5. HTTP Adapter Test (Full Stack)")
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        r = await client.post("/api/transfer?source_id=ACC1&target_id=ACC2&amount=50.0")
        assert r.status_code == 200
        print("  ✓ HTTP transfer: 200 OK")

        r = await client.get("/api/accounts/ACC1")
        print(f"  ✓ ACC1 balance via HTTP: {r.json()['balance']}")

        r = await client.post("/api/transfer?source_id=ACC1&target_id=ACC2&amount=99999")
        assert r.status_code == 400
        print(f"  ✓ Insufficient funds via HTTP: 400 ({r.json()['detail']})")


def main():
    print("═" * 60)
    print("  MOD-11: Hexagonal Architecture Transformation")
    print("═" * 60)
    asyncio.run(run_all_demos())
    print("\n" + "═" * 60)
    print("  MOD-11 Complete! Key takeaways:")
    print("  • Domain Layer = pure Python. ZERO framework imports.")
    print("  • Value Objects are immutable (frozen dataclass). Entities have ID.")
    print("  • Aggregates enforce business rules. External code uses root methods only.")
    print("  • Ports (ABC/Protocol) define interfaces. Adapters implement them.")
    print("  • FastAPI routes are Primary Adapters. DB/Cache are Secondary Adapters.")
    print("  • Use Cases depend on Ports, NOT on concrete implementations.")
    print("  • Domain events record what happened (for event sourcing/CQRS later).")
    print("  • Testing: domain logic runs without HTTP, DB, or any infrastructure.")
    print("═" * 60)


if __name__ == "__main__":
    main()
