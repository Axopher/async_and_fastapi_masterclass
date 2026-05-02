"""
══════════════════════════════════════════════════════════════════════════════
MOD-12 · CQRS, Event Sourcing & Microservices
FastAPI Mastery Curriculum — God Level Phase

Topics (8/8 from curriculum):
  1. CQRS: separating command and query models
  2. Mediator pattern with command/query bus
  3. Event Sourcing: append-only event log, projections
  4. Outbox pattern for reliable event publishing
  5. Kafka with aiokafka — producing and consuming
  6. Saga pattern for distributed transactions
  7. API Gateway pattern with FastAPI
  8. Service mesh, circuit breaker (tenacity)

Run: .venv/bin/python3 mod12_cqrs_event_sourcing.py
══════════════════════════════════════════════════════════════════════════════
"""

from __future__ import annotations

import asyncio
import time
import uuid
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any, Callable

from fastapi import FastAPI


def section(title: str):
    print(f"\n{'─'*60}\n  {title}\n{'─'*60}")


app = FastAPI(title="MOD-12: CQRS, Event Sourcing & Microservices")


# ═════════════════════════════════════════════════════════════════════════════
# 1. CQRS: Separating Command and Query Models
# ═════════════════════════════════════════════════════════════════════════════
"""
THEORY: Why Separate Reads from Writes?

  In a typical CRUD app:
    - Same User model for creating, reading, updating
    - Same DB table for writes AND reads
    - Same indexes optimized for... nothing specific

  Problem at scale:
    - Reads are 90% of traffic (list users, search, dashboards)
    - Writes need strong consistency, complex validation
    - One model can't be optimized for both

  CQRS splits your system into two sides:

  ┌─────────────────────────────────────────────────────────────────┐
  │                     COMMAND SIDE (Writes)                       │
  │                                                                 │
  │  Client → Command DTO → Command Handler → Domain → Write DB   │
  │                                                                 │
  │  • Complex validation and business rules                       │
  │  • Normalized relational schema (3NF)                          │
  │  • Optimized for data integrity                                │
  │  • Returns: success/failure (no data)                          │
  ├─────────────────────────────────────────────────────────────────┤
  │                     QUERY SIDE (Reads)                          │
  │                                                                 │
  │  Client → Query DTO → Query Handler → Read Model → Response   │
  │                                                                 │
  │  • No business logic, no validation                            │
  │  • Denormalized schema (flat DTOs)                             │
  │  • Optimized for fast reads (pre-computed views)               │
  │  • Can use a separate DB (Elasticsearch, Redis, read replica)  │
  │  • Returns: data (DTOs)                                        │
  └─────────────────────────────────────────────────────────────────┘

  How data flows from Write → Read:
    Command Handler → saves to Write DB → publishes Domain Event
    → Event Handler (Projection) → updates Read Model
"""


# ═════════════════════════════════════════════════════════════════════════════
# 2. Mediator Pattern — Command/Query Bus
# ═════════════════════════════════════════════════════════════════════════════
"""
THEORY: The Mediator Decouples Routes from Handlers

  Without Mediator:
    @app.post("/users")
    async def create_user(data, use_case: CreateUserUseCase = Depends(...)):
        return await use_case.execute(data)
    
    Every route directly imports and depends on a specific Use Case class.
    If you add logging, auth, or tracing, you modify every route.

  With Mediator:
    @app.post("/users")
    async def create_user(data, mediator: Mediator = Depends(...)):
        return await mediator.send(CreateUserCommand(name=data.name))
    
    The route only knows about the Mediator. It sends a Command.
    The Mediator routes it to the correct Handler. You can add
    cross-cutting concerns (logging, timing) in ONE place: the Mediator.
"""

# ── Command/Query base types ──────────────────────────────────────────────
@dataclass(frozen=True)
class Command:
    """Base for all commands (write operations)."""
    pass

@dataclass(frozen=True)
class Query:
    """Base for all queries (read operations)."""
    pass

CommandHandler = Callable  # type alias for clarity
QueryHandler = Callable

class Mediator:
    """
    Routes Commands to CommandHandlers and Queries to QueryHandlers.
    Central place to add logging, timing, auth, etc.
    """
    def __init__(self):
        self._command_handlers: dict[type, CommandHandler] = {}
        self._query_handlers: dict[type, QueryHandler] = {}

    def register_command(self, command_type: type, handler: CommandHandler):
        self._command_handlers[command_type] = handler

    def register_query(self, query_type: type, handler: QueryHandler):
        self._query_handlers[query_type] = handler

    async def send(self, command: Command) -> Any:
        """Dispatch a command to its handler."""
        handler = self._command_handlers.get(type(command))
        if not handler:
            raise ValueError(f"No handler for {type(command).__name__}")
        
        # Cross-cutting: timing
        start = time.perf_counter()
        result = await handler(command)
        elapsed = time.perf_counter() - start
        print(f"  [Mediator] {type(command).__name__} handled in {elapsed:.4f}s")
        return result

    async def query(self, query: Query) -> Any:
        """Dispatch a query to its handler."""
        handler = self._query_handlers.get(type(query))
        if not handler:
            raise ValueError(f"No handler for {type(query).__name__}")
        return await handler(query)


# ═════════════════════════════════════════════════════════════════════════════
# 3. Event Sourcing: Append-Only Event Log + Projections
# ═════════════════════════════════════════════════════════════════════════════
"""
THEORY: Event Sourcing — State is Derived, Not Stored

  Traditional (State Sourcing):
    UPDATE accounts SET balance = 350 WHERE id = 'ACC1';
    // The history of how we got to 350 is LOST.

  Event Sourcing:
    INSERT INTO events (aggregate_id, type, data) VALUES
      ('ACC1', 'AccountOpened',  '{"balance": 0}'),
      ('ACC1', 'FundsDeposited', '{"amount": 500}'),
      ('ACC1', 'FundsWithdrawn', '{"amount": 150}');
    // Current balance = replay: 0 + 500 - 150 = 350
    // We have a PERFECT audit log. We can rebuild state at any point in time.

  Benefits:
    1. Perfect audit trail (compliance, debugging)
    2. Temporal queries ("what was the balance on Jan 15?")
    3. Event replay (rebuild projections, fix bugs retroactively)
    4. Natural fit with CQRS (events update the Read Model)

  Downsides:
    1. Complexity (not for simple CRUD)
    2. Event schema evolution (versioning events is hard)
    3. Eventual consistency (Read Model lags behind Write Model)
"""

@dataclass(frozen=True)
class StoredEvent:
    event_id: str
    aggregate_id: str
    event_type: str
    data: dict[str, Any]
    version: int
    timestamp: datetime = field(default_factory=lambda: datetime.now(timezone.utc))


class EventStore:
    """Append-only event log. The single source of truth."""
    def __init__(self):
        self._events: dict[str, list[StoredEvent]] = {}
    
    async def append(self, event: StoredEvent):
        if event.aggregate_id not in self._events:
            self._events[event.aggregate_id] = []
        self._events[event.aggregate_id].append(event)
        print(f"  [EventStore] v{event.version} {event.event_type} for {event.aggregate_id}")
    
    async def get_events(self, aggregate_id: str) -> list[StoredEvent]:
        return self._events.get(aggregate_id, [])
    
    async def get_all_events(self) -> list[StoredEvent]:
        return [e for events in self._events.values() for e in events]


# ── Projections (Event → Read Model) ──────────────────────────────────────
_user_read_model: dict[str, dict] = {}

async def user_projection(event: StoredEvent):
    """Listens to events and updates the Read Model (denormalized view)."""
    if event.event_type == "UserCreated":
        _user_read_model[event.aggregate_id] = {
            "id": event.aggregate_id,
            "name": event.data["name"],
            "email": event.data["email"],
            "created_at": event.timestamp.isoformat(),
            "order_count": 0,
        }
        print(f"  [Projection] Created read model for {event.aggregate_id}")
    
    elif event.event_type == "OrderPlaced":
        user_id = event.data.get("user_id", "")
        if user_id in _user_read_model:
            _user_read_model[user_id]["order_count"] += 1
            print(f"  [Projection] Incremented order_count for {user_id}")


# ═════════════════════════════════════════════════════════════════════════════
# COMMANDS & QUERIES (CQRS in action)
# ═════════════════════════════════════════════════════════════════════════════

event_store = EventStore()

@dataclass(frozen=True)
class CreateUserCommand(Command):
    name: str = ""
    email: str = ""

@dataclass(frozen=True)
class GetUserQuery(Query):
    user_id: str = ""


async def handle_create_user(cmd: CreateUserCommand) -> str:
    user_id = f"U-{uuid.uuid4().hex[:6]}"
    event = StoredEvent(
        event_id=f"E-{uuid.uuid4().hex[:6]}",
        aggregate_id=user_id,
        event_type="UserCreated",
        data={"name": cmd.name, "email": cmd.email},
        version=1,
    )
    await event_store.append(event)
    await user_projection(event)  # In prod, this happens asynchronously
    return user_id


async def handle_get_user(query: GetUserQuery) -> dict | None:
    """Query handler: reads from the optimized Read Model, NOT from the event store."""
    return _user_read_model.get(query.user_id)


# Wire up the Mediator
mediator = Mediator()
mediator.register_command(CreateUserCommand, handle_create_user)
mediator.register_query(GetUserQuery, handle_get_user)


# ═════════════════════════════════════════════════════════════════════════════
# 4. Outbox Pattern for Reliable Event Publishing
# ═════════════════════════════════════════════════════════════════════════════
"""
THEORY: The Dual-Write Problem & Its Solution

  Problem (Dual Write):
    await db.save(user)              # Step 1: Write to DB
    await kafka.publish(user_event)  # Step 2: Publish to Kafka
    
    What if Step 1 succeeds but Kafka is down? Inconsistency.
    What if both succeed but the app crashes between them? Data loss.

  Solution: Transactional Outbox

    BEGIN TRANSACTION;
      INSERT INTO users (id, name) VALUES ('U1', 'Alice');
      INSERT INTO outbox (event_type, payload) VALUES ('UserCreated', '{"id":"U1"}');
    COMMIT;
    // ATOMIC. Either both happen or neither.

    // A separate Outbox Relay Worker polls the outbox table:
    SELECT * FROM outbox WHERE published = false LIMIT 100;
    // For each row: publish to Kafka → mark as published
    // If Kafka is down, the row stays and will be retried next poll

  This guarantees AT-LEAST-ONCE delivery. The consumer must be idempotent.
"""

@dataclass
class OutboxEntry:
    id: str
    event_type: str
    payload: dict
    published: bool = False
    created_at: datetime = field(default_factory=lambda: datetime.now(timezone.utc))

_outbox: list[OutboxEntry] = []

async def save_with_outbox(user_data: dict) -> None:
    """Simulates an atomic DB write + outbox insert."""
    print("\n  [DB Transaction] BEGIN")
    print(f"  [DB Transaction] INSERT INTO users: {user_data}")
    
    entry = OutboxEntry(
        id=f"OB-{uuid.uuid4().hex[:6]}",
        event_type="UserRegistered",
        payload=user_data,
    )
    _outbox.append(entry)
    print(f"  [DB Transaction] INSERT INTO outbox: {entry.event_type}")
    print("  [DB Transaction] COMMIT (atomic)")

async def outbox_relay_worker() -> int:
    """
    Polls the outbox table and publishes to Kafka/Redis.
    In production, this runs as a separate background process.
    """
    published = 0
    for entry in _outbox:
        if not entry.published:
            print(f"  [OutboxWorker] Publishing {entry.event_type} → Kafka")
            # await kafka_producer.send(entry.event_type, entry.payload)
            entry.published = True
            published += 1
    return published


# ═════════════════════════════════════════════════════════════════════════════
# 5. Kafka with aiokafka — Producing and Consuming
# ═════════════════════════════════════════════════════════════════════════════
"""
THEORY: Kafka in FastAPI Applications

  Kafka is a distributed event streaming platform. Unlike Redis Pub/Sub:
    - Messages are PERSISTED to disk (survive broker restarts)
    - Messages are REPLAYED by consumers (at-least-once delivery)
    - Consumers track their position (offset) in the log
    - Massive throughput (millions of events/second)

  PRODUCER (FastAPI → Kafka):
    from aiokafka import AIOKafkaProducer

    producer = AIOKafkaProducer(bootstrap_servers="kafka:9092")
    await producer.start()

    # In your route or outbox relay:
    await producer.send_and_wait(
        topic="user-events",
        key=b"user-123",              # Ensures ordering per user
        value=json.dumps(event).encode(),
    )

    await producer.stop()

  CONSUMER (Separate worker process):
    from aiokafka import AIOKafkaConsumer

    consumer = AIOKafkaConsumer(
        "user-events",
        bootstrap_servers="kafka:9092",
        group_id="email-service",      # Consumer group for load balancing
        auto_offset_reset="earliest",  # Start from beginning if no offset saved
    )
    await consumer.start()

    async for msg in consumer:
        event = json.loads(msg.value)
        await handle_event(event)
        # Offset is auto-committed periodically

    await consumer.stop()

  KEY CONCEPTS:
    - Topics: Named channels (e.g., "user-events", "order-events")
    - Partitions: Topics are split for parallelism. Key-based routing ensures ordering.
    - Consumer Groups: Multiple consumers in a group split partitions among themselves.
    - Offsets: Each consumer tracks where it left off. Can replay from any point.
"""


# ═════════════════════════════════════════════════════════════════════════════
# 6. Saga Pattern for Distributed Transactions
# ═════════════════════════════════════════════════════════════════════════════
"""
THEORY: How to Handle Transactions Across Microservices

  Problem: Creating an order involves 3 services:
    1. Order Service → create order (reserve items)
    2. Payment Service → charge credit card
    3. Inventory Service → decrement stock
    
  In a monolith, you'd use a DB transaction. In microservices, you can't.
  If Payment succeeds but Inventory fails, you need to UNDO the payment.

  Solution: The Saga Pattern (Choreography or Orchestration)

  CHOREOGRAPHY (Event-driven, decentralized):
    Order Created → Payment Service listens → Payment Charged
    Payment Charged → Inventory Service listens → Stock Reserved
    Stock Reserve Failed → Payment Service listens → Payment Refunded (compensation)

  ORCHESTRATION (Central coordinator):
    Saga Orchestrator:
      Step 1: call Order Service → create order
      Step 2: call Payment Service → charge
      Step 3: call Inventory Service → reserve
      If Step 3 fails:
        Compensate Step 2: call Payment Service → refund
        Compensate Step 1: call Order Service → cancel order
"""

@dataclass
class SagaStep:
    name: str
    action: Callable
    compensation: Callable

class SagaOrchestrator:
    """
    Executes a series of steps. If any step fails, it runs compensations
    in reverse order for all previously completed steps.
    """
    def __init__(self, steps: list[SagaStep]):
        self.steps = steps
    
    async def execute(self, context: dict) -> dict:
        completed: list[SagaStep] = []
        
        for step in self.steps:
            try:
                print(f"  [Saga] Executing: {step.name}")
                await step.action(context)
                completed.append(step)
            except Exception as e:
                print(f"  [Saga] FAILED at {step.name}: {e}")
                print(f"  [Saga] Rolling back {len(completed)} completed steps...")
                
                for comp_step in reversed(completed):
                    print(f"  [Saga] Compensating: {comp_step.name}")
                    await comp_step.compensation(context)
                
                context["status"] = "rolled_back"
                context["failed_at"] = step.name
                return context
        
        context["status"] = "completed"
        return context


# Saga steps for an order flow
async def create_order(ctx: dict):
    ctx["order_id"] = "ORD-001"
    print(f"    Created order {ctx['order_id']}")

async def cancel_order(ctx: dict):
    print(f"    Cancelled order {ctx.get('order_id')}")

async def charge_payment(ctx: dict):
    ctx["payment_id"] = "PAY-001"
    print(f"    Charged payment {ctx['payment_id']}")

async def refund_payment(ctx: dict):
    print(f"    Refunded payment {ctx.get('payment_id')}")

async def reserve_inventory(ctx: dict):
    # Simulate failure
    if ctx.get("simulate_failure"):
        raise Exception("Out of stock!")
    ctx["inventory_reserved"] = True
    print(f"    Reserved inventory for {ctx.get('order_id')}")

async def release_inventory(ctx: dict):
    print(f"    Released inventory for {ctx.get('order_id')}")


# ═════════════════════════════════════════════════════════════════════════════
# 7. API Gateway Pattern with FastAPI
# ═════════════════════════════════════════════════════════════════════════════
"""
THEORY: FastAPI as an API Gateway

  An API Gateway sits in front of your microservices and provides:
    - Single entry point for all clients
    - Request routing to appropriate services
    - Authentication/authorization (centralized)
    - Rate limiting
    - Response aggregation (combine data from multiple services)
    - Protocol translation (REST → gRPC, etc.)

  Example:

    @app.get("/api/dashboard/{user_id}")
    async def dashboard(user_id: int):
        '''Aggregates data from 3 internal microservices.'''
        async with httpx.AsyncClient() as client:
            user_task = client.get(f"http://user-service/users/{user_id}")
            orders_task = client.get(f"http://order-service/users/{user_id}/orders")
            metrics_task = client.get(f"http://metrics-service/users/{user_id}")
            
            user_resp, orders_resp, metrics_resp = await asyncio.gather(
                user_task, orders_task, metrics_task,
                return_exceptions=True
            )
            
            return {
                "user": user_resp.json() if not isinstance(user_resp, Exception) else None,
                "orders": orders_resp.json() if not isinstance(orders_resp, Exception) else None,
                "metrics": metrics_resp.json() if not isinstance(metrics_resp, Exception) else None,
            }

  KEY INSIGHT: The gateway uses asyncio.gather to call all services
  CONCURRENTLY. If each service takes 100ms, the total is ~100ms (not 300ms).
"""


# ═════════════════════════════════════════════════════════════════════════════
# 8. Circuit Breaker with tenacity
# ═════════════════════════════════════════════════════════════════════════════
"""
THEORY: Preventing Cascading Failures

  Problem: Service A calls Service B. Service B is down.
  Service A keeps retrying → exhausts its connection pool → Service A goes down.
  Service C calls Service A → Service C goes down. CASCADING FAILURE.

  Solution: Circuit Breaker (like a household electrical breaker)

  Three states:
    CLOSED  → Normal operation. Requests flow through.
    OPEN    → Service is known to be down. Requests fail IMMEDIATELY (fast fail).
              After a timeout, transitions to HALF-OPEN.
    HALF-OPEN → Allows ONE request through.
              If it succeeds → CLOSED (service recovered).
              If it fails → OPEN again (still down).

  Implementation with tenacity:

    pip install tenacity

    from tenacity import retry, stop_after_attempt, wait_exponential, CircuitBreaker

    # Simple retry with exponential backoff:
    @retry(
        stop=stop_after_attempt(3),           # Max 3 attempts
        wait=wait_exponential(multiplier=1, max=10),  # 1s, 2s, 4s...
        reraise=True,
    )
    async def call_external_service():
        async with httpx.AsyncClient(timeout=5.0) as client:
            r = await client.get("http://flaky-service/data")
            r.raise_for_status()
            return r.json()

  Manual Circuit Breaker:
"""

class CircuitBreaker:
    """
    Simple circuit breaker implementation.
    In production, use tenacity or pybreaker.
    """
    def __init__(self, failure_threshold: int = 3, recovery_timeout: float = 10.0):
        self.failure_threshold = failure_threshold
        self.recovery_timeout = recovery_timeout
        self.failure_count = 0
        self.last_failure_time = 0.0
        self.state = "CLOSED"  # CLOSED, OPEN, HALF_OPEN

    async def call(self, func, *args, **kwargs):
        if self.state == "OPEN":
            if time.time() - self.last_failure_time > self.recovery_timeout:
                self.state = "HALF_OPEN"
                print("  [CB] State: HALF_OPEN (trying one request)")
            else:
                raise Exception("Circuit breaker is OPEN — failing fast")

        try:
            result = await func(*args, **kwargs)
            if self.state == "HALF_OPEN":
                self.state = "CLOSED"
                self.failure_count = 0
                print("  [CB] State: CLOSED (service recovered)")
            return result
        except Exception as e:
            self.failure_count += 1
            self.last_failure_time = time.time()
            if self.failure_count >= self.failure_threshold:
                self.state = "OPEN"
                print(f"  [CB] State: OPEN (failed {self.failure_count} times)")
            raise


# ═════════════════════════════════════════════════════════════════════════════
# SMOKE TESTS
# ═════════════════════════════════════════════════════════════════════════════

async def run_all_demos():
    # ── 1-2. CQRS + Mediator ──────────────────────────────────────────────
    section("1-2. CQRS + Mediator Pattern")
    
    print("  --- Command Side (Write) ---")
    user_id = await mediator.send(CreateUserCommand(name="Alice", email="alice@example.com"))
    print(f"  Created user: {user_id}")
    
    await mediator.send(CreateUserCommand(name="Bob", email="bob@example.com"))

    print("\n  --- Query Side (Read from optimized Read Model) ---")
    user = await mediator.query(GetUserQuery(user_id=user_id))
    print(f"  Query result: {user}")
    assert user is not None
    assert user["name"] == "Alice"
    print("  ✓ CQRS working: writes go to Event Store, reads from Read Model")

    # ── 3. Event Sourcing ─────────────────────────────────────────────────
    section("3. Event Sourcing — Event Replay")
    events = await event_store.get_events(user_id)
    print(f"  Events for {user_id}: {len(events)} event(s)")
    for e in events:
        print(f"    v{e.version} | {e.event_type} | {e.data}")
    print("  ✓ Complete audit trail preserved")

    # ── 4. Outbox Pattern ─────────────────────────────────────────────────
    section("4. Transactional Outbox Pattern")
    await save_with_outbox({"id": "U-999", "name": "Charlie"})
    count = await outbox_relay_worker()
    print(f"  ✓ Published {count} events from outbox to Kafka")

    # ── 6. Saga Pattern ───────────────────────────────────────────────────
    section("6. Saga Pattern — Distributed Transactions")
    
    print("  --- Saga: Happy Path ---")
    saga = SagaOrchestrator([
        SagaStep("Create Order", create_order, cancel_order),
        SagaStep("Charge Payment", charge_payment, refund_payment),
        SagaStep("Reserve Inventory", reserve_inventory, release_inventory),
    ])
    result = await saga.execute({})
    assert result["status"] == "completed"
    print(f"  ✓ Saga completed: {result['status']}")

    print("\n  --- Saga: Failure + Compensation ---")
    saga2 = SagaOrchestrator([
        SagaStep("Create Order", create_order, cancel_order),
        SagaStep("Charge Payment", charge_payment, refund_payment),
        SagaStep("Reserve Inventory", reserve_inventory, release_inventory),
    ])
    result = await saga2.execute({"simulate_failure": True})
    assert result["status"] == "rolled_back"
    print(f"  ✓ Saga rolled back at: {result['failed_at']}")

    # ── 8. Circuit Breaker ────────────────────────────────────────────────
    section("8. Circuit Breaker Pattern")
    cb = CircuitBreaker(failure_threshold=2, recovery_timeout=1.0)
    
    async def flaky_service():
        raise ConnectionError("Service unavailable")
    
    # Trigger failures to open the breaker
    for i in range(3):
        try:
            await cb.call(flaky_service)
        except Exception as e:
            print(f"  Attempt {i+1}: {e}")
    
    print(f"  Circuit state: {cb.state}")
    assert cb.state == "OPEN"
    
    # Fast fail while OPEN
    try:
        await cb.call(flaky_service)
    except Exception as e:
        print(f"  ✓ Fast fail (no network call): {e}")

    # Wait for recovery timeout
    await asyncio.sleep(1.1)
    cb.state = "HALF_OPEN"  # Simulate timeout expiry
    
    async def recovered_service():
        return {"status": "ok"}
    
    result = await cb.call(recovered_service)
    print(f"  ✓ Service recovered, circuit CLOSED: {result}")
    assert cb.state == "CLOSED"


def main():
    print("═" * 60)
    print("  MOD-12: CQRS, Event Sourcing & Microservices")
    print("═" * 60)
    asyncio.run(run_all_demos())
    print("\n" + "═" * 60)
    print("  MOD-12 Complete! Key takeaways:")
    print("  • CQRS: separate write models (Commands) from read models (Queries)")
    print("  • Mediator: routes commands/queries, adds cross-cutting concerns")
    print("  • Event Sourcing: append-only log IS the source of truth")
    print("  • Projections: transform events into denormalized Read Models")
    print("  • Outbox Pattern: atomic DB + event publish (at-least-once delivery)")
    print("  • Kafka: persistent event streaming with consumer groups")
    print("  • Saga: distributed transactions with compensating actions")
    print("  • Circuit Breaker: OPEN → fast fail → HALF_OPEN → test → CLOSED")
    print("═" * 60)


if __name__ == "__main__":
    main()
