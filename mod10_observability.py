"""
══════════════════════════════════════════════════════════════════════════════
MOD-10 · Observability & Production Ops
FastAPI Mastery Curriculum — Advanced Phase

Topics (8/8 from curriculum):
  1. Structured logging with structlog — JSON logs
  2. OpenTelemetry tracing — auto and manual instrumentation
  3. Prometheus metrics with prometheus-fastapi-instrumentator
  4. Health check endpoints — liveness vs readiness
  5. Graceful shutdown handling in async apps
  6. Docker, multi-stage builds, uvicorn + gunicorn
  7. Kubernetes deployment — probes, replicas, rolling updates
  8. Exception handling middleware and error reporting (Sentry)

Run: .venv/bin/python3 mod10_observability.py
══════════════════════════════════════════════════════════════════════════════
"""

from __future__ import annotations

import asyncio
import logging
import time
import traceback
import uuid
from typing import Any

import httpx
from fastapi import FastAPI, Request, Response
from fastapi.responses import JSONResponse
from starlette.middleware.base import BaseHTTPMiddleware


def section(title: str):
    print(f"\n{'─'*60}\n  {title}\n{'─'*60}")


app = FastAPI(title="MOD-10: Observability & Production Ops")


# ═════════════════════════════════════════════════════════════════════════════
# 1. Structured Logging with structlog — JSON Logs
# ═════════════════════════════════════════════════════════════════════════════
"""
THEORY: Why Structured Logging Matters

  Standard Python logging:
    logging.info("User alice created order 456 for $99.99")
  
  This is a human-readable string. To search for all orders by "alice" or
  orders over $50, you'd need regex. Regex on logs is fragile and slow.

  Structured logging (JSON):
    {"event": "order_created", "user": "alice", "order_id": 456, "amount": 99.99}

  Now you can use Elasticsearch, Datadog, or CloudWatch Insights to query:
    event = "order_created" AND amount > 50

  structlog SETUP:

    pip install structlog

    import structlog

    structlog.configure(
        processors=[
            structlog.contextvars.merge_contextvars,     # Merge context from middleware
            structlog.processors.add_log_level,          # Add "level": "info"
            structlog.processors.TimeStamper(fmt="iso"), # Add ISO timestamp
            structlog.processors.StackInfoRenderer(),    # Add stack traces
            structlog.processors.format_exc_info,        # Format exceptions
            structlog.processors.JSONRenderer(),          # Output as JSON
        ],
        wrapper_class=structlog.make_filtering_bound_logger(logging.INFO),
        context_class=dict,
        logger_factory=structlog.PrintLoggerFactory(),
    )

    # Usage:
    log = structlog.get_logger()
    log.info("order_created", user="alice", order_id=456, amount=99.99)
    # Output: {"event": "order_created", "user": "alice", "order_id": 456, 
    #          "amount": 99.99, "level": "info", "timestamp": "2024-..."}

  CONTEXT BINDING (the killer feature):
    In middleware, bind the request_id to the logger context:
    
    structlog.contextvars.bind_contextvars(request_id=request_id)
    
    Now EVERY log line in that request automatically includes request_id,
    without passing it through every function call. This lets you trace a 
    single request through your entire codebase.
"""

# Simple structured logger for the demo (no structlog dependency)
class StructuredLogger:
    """Simulates structlog's JSON output for the demo."""
    def __init__(self, **context):
        self.context = context
    
    def bind(self, **kwargs) -> StructuredLogger:
        new_ctx = {**self.context, **kwargs}
        return StructuredLogger(**new_ctx)
    
    def info(self, event: str, **kwargs):
        entry = {"event": event, "level": "info", **self.context, **kwargs}
        print(f"    {entry}")
    
    def error(self, event: str, **kwargs):
        entry = {"event": event, "level": "error", **self.context, **kwargs}
        print(f"    {entry}")

log = StructuredLogger()


# ═════════════════════════════════════════════════════════════════════════════
# 2. OpenTelemetry Tracing
# ═════════════════════════════════════════════════════════════════════════════
"""
THEORY: Distributed Tracing — Following a Request Across Services

  In a microservices system:
    Client → API Gateway → User Service → Order Service → Payment Service

  A request touches 4 services. When it's slow, WHICH service is the bottleneck?

  OpenTelemetry (OTel) solves this:
    - Every request gets a unique TRACE ID
    - Each service creates a SPAN (a timed operation within the trace)
    - Spans are sent to a backend (Jaeger, Zipkin, Datadog, Grafana Tempo)
    - You get a waterfall view of exactly where time was spent

  SETUP with FastAPI:
    pip install opentelemetry-api opentelemetry-sdk \
                opentelemetry-instrumentation-fastapi \
                opentelemetry-exporter-otlp

    from opentelemetry import trace
    from opentelemetry.sdk.trace import TracerProvider
    from opentelemetry.sdk.trace.export import BatchSpanProcessor
    from opentelemetry.exporter.otlp.proto.grpc.trace_exporter import OTLPSpanExporter
    from opentelemetry.instrumentation.fastapi import FastAPIInstrumentor

    # Configure the tracer
    provider = TracerProvider()
    processor = BatchSpanProcessor(OTLPSpanExporter(endpoint="http://jaeger:4317"))
    provider.add_span_processor(processor)
    trace.set_tracer_provider(provider)

    # Auto-instrument FastAPI (creates spans for every request automatically)
    FastAPIInstrumentor.instrument_app(app)

    # Manual instrumentation for custom spans:
    tracer = trace.get_tracer(__name__)

    async def process_payment(order_id: int):
        with tracer.start_as_current_span("process_payment") as span:
            span.set_attribute("order.id", order_id)
            # ... your code
            span.add_event("payment_charged")

  RESULT: In Jaeger UI, you see:
    ┌─ GET /checkout (120ms) ─────────────────────────────┐
    │  ├─ validate_cart (5ms)                              │
    │  ├─ process_payment (80ms) ← HERE'S THE BOTTLENECK │
    │  │  ├─ stripe_api_call (75ms)                       │
    │  └─ send_confirmation_email (30ms)                  │
    └─────────────────────────────────────────────────────┘
"""


# ═════════════════════════════════════════════════════════════════════════════
# 3. Prometheus Metrics
# ═════════════════════════════════════════════════════════════════════════════
"""
THEORY: Metrics for Alerting and Dashboards

  Logs tell you WHAT happened. Metrics tell you HOW MUCH and HOW FAST.

  Key metrics for any API:
    - Request count (total, per endpoint, per status code)
    - Request duration (histogram: p50, p95, p99)
    - Active requests (gauge: how many requests are in-flight right now)
    - Error rate (counter: 5xx errors / total requests)

  SETUP:
    pip install prometheus-fastapi-instrumentator

    from prometheus_fastapi_instrumentator import Instrumentator

    # In your app factory:
    Instrumentator().instrument(app).expose(app, endpoint="/metrics")
    
    # That's it! Now:
    # GET /metrics → Prometheus-format metrics
    # Hook this up to Prometheus + Grafana for dashboards and alerts

  CUSTOM METRICS:
    from prometheus_client import Counter, Histogram

    payment_counter = Counter(
        "payments_total", "Total payments processed",
        labelnames=["status", "currency"]
    )
    payment_duration = Histogram(
        "payment_duration_seconds", "Payment processing time"
    )

    @app.post("/pay")
    async def pay():
        with payment_duration.time():
            result = await process_payment()
        payment_counter.labels(status="success", currency="USD").inc()

  ALERTING RULE (in Prometheus):
    # Alert if error rate exceeds 1% for 5 minutes
    - alert: HighErrorRate
      expr: rate(http_requests_total{status=~"5.."}[5m]) / rate(http_requests_total[5m]) > 0.01
      for: 5m
"""


# ═════════════════════════════════════════════════════════════════════════════
# 4. Health Check Endpoints — Liveness vs Readiness
# ═════════════════════════════════════════════════════════════════════════════
"""
THEORY: Two Types of Health Checks (Kubernetes Needs Both)

  LIVENESS: "Is the process alive and not deadlocked?"
    - Should ALWAYS return 200 if the Python process is running
    - If it fails, Kubernetes RESTARTS the pod
    - Do NOT check external dependencies here (DB, Redis)
    - Why? If your DB is down, restarting your app won't fix it

  READINESS: "Is the app ready to serve traffic?"
    - Check DB connection, Redis connection, required config
    - If it fails, Kubernetes stops sending traffic to this pod
    - But does NOT restart it — waits for it to recover
"""

@app.get("/health/live")
async def liveness():
    """Liveness probe. Always returns 200 if the process is running."""
    return {"status": "alive"}


@app.get("/health/ready")
async def readiness():
    """
    Readiness probe. Checks that critical dependencies are reachable.
    In production, check DB and Redis connections here.
    """
    checks = {}

    # Check DB (simulated)
    try:
        # In prod: await db.execute(text("SELECT 1"))
        checks["database"] = "ok"
    except Exception as e:
        checks["database"] = f"error: {e}"

    # Check Redis (simulated)
    try:
        # In prod: await redis.ping()
        checks["cache"] = "ok"
    except Exception as e:
        checks["cache"] = f"error: {e}"

    all_ok = all(v == "ok" for v in checks.values())
    return JSONResponse(
        content={"status": "ready" if all_ok else "degraded", "checks": checks},
        status_code=200 if all_ok else 503,
    )


# ═════════════════════════════════════════════════════════════════════════════
# 5. Graceful Shutdown Handling
# ═════════════════════════════════════════════════════════════════════════════
"""
THEORY: What Happens When Kubernetes Sends SIGTERM

  1. Kubernetes sends SIGTERM to your container
  2. Kubernetes IMMEDIATELY stops sending NEW traffic (removes from load balancer)
  3. Your app gets a grace period (default 30s) to finish in-flight requests
  4. After 30s, Kubernetes sends SIGKILL (force kill)

  FastAPI LIFESPAN handles this:

    from contextlib import asynccontextmanager

    @asynccontextmanager
    async def lifespan(app):
        # STARTUP
        app.state.db = await create_db_pool()
        app.state.redis = await create_redis_pool()
        print("App started, connections open")
        
        yield  # ← App is live here, handling requests
        
        # SHUTDOWN (runs on SIGTERM)
        print("Shutting down gracefully...")
        await app.state.redis.close()         # Close Redis connections
        await app.state.db.dispose()           # Close DB connections
        # Flush any pending metrics/logs
        print("Cleanup complete")

  CRITICAL: Uvicorn forwards SIGTERM to the lifespan's shutdown.
  Do NOT use @app.on_event("shutdown") — it's deprecated.
"""


# ═════════════════════════════════════════════════════════════════════════════
# 6. Docker & Multi-Stage Builds
# ═════════════════════════════════════════════════════════════════════════════
"""
THEORY: Production Dockerfile for FastAPI

  Multi-stage build: Stage 1 installs dependencies (big image with gcc, etc.)
  Stage 2 copies only the installed packages (small, secure image).

    # ── Stage 1: Builder ────────────────────────────────────
    FROM python:3.12-slim AS builder
    
    WORKDIR /app
    
    # Install dependencies into a virtual environment
    RUN python -m venv /opt/venv
    ENV PATH="/opt/venv/bin:$PATH"
    
    COPY requirements.txt .
    RUN pip install --no-cache-dir -r requirements.txt
    
    # ── Stage 2: Runtime ────────────────────────────────────
    FROM python:3.12-slim
    
    # Copy the venv from the builder (no gcc, no build tools)
    COPY --from=builder /opt/venv /opt/venv
    ENV PATH="/opt/venv/bin:$PATH"
    
    WORKDIR /app
    COPY . .
    
    # Run with Gunicorn + Uvicorn workers
    # Gunicorn manages worker processes (restart on crash, etc.)
    # Uvicorn workers handle async I/O
    CMD ["gunicorn", "app.main:app", \
         "-k", "uvicorn.workers.UvicornWorker", \
         "-w", "4", \
         "--bind", "0.0.0.0:8000", \
         "--timeout", "120", \
         "--graceful-timeout", "30"]

  WHY gunicorn + uvicorn?
    - Uvicorn alone: single process. If it crashes, your app is down.
    - Gunicorn: process manager. Spawns N uvicorn workers. If one crashes,
      gunicorn restarts it. Also handles SIGTERM gracefully.
    - Rule of thumb: workers = 2 × CPU cores + 1
"""


# ═════════════════════════════════════════════════════════════════════════════
# 7. Kubernetes Deployment
# ═════════════════════════════════════════════════════════════════════════════
"""
THEORY: Production Kubernetes Manifest for FastAPI

    apiVersion: apps/v1
    kind: Deployment
    metadata:
      name: fastapi-app
    spec:
      replicas: 3                          # Run 3 pods
      strategy:
        type: RollingUpdate                # Zero-downtime deploys
        rollingUpdate:
          maxSurge: 1                      # Add 1 new pod before removing old
          maxUnavailable: 0                # Never have fewer than 3 pods running
      template:
        spec:
          containers:
          - name: api
            image: myregistry/fastapi-app:v1.2.3
            ports:
            - containerPort: 8000
            
            # Resource limits (prevent noisy neighbor problem)
            resources:
              requests:
                cpu: "250m"                # 0.25 CPU cores guaranteed
                memory: "256Mi"
              limits:
                cpu: "1000m"               # Can burst to 1 core
                memory: "512Mi"            # OOM-killed if exceeded
            
            # Liveness probe — restart pod if app is deadlocked
            livenessProbe:
              httpGet:
                path: /health/live
                port: 8000
              initialDelaySeconds: 10      # Wait 10s after start
              periodSeconds: 15            # Check every 15s
              failureThreshold: 3          # Restart after 3 failures
            
            # Readiness probe — stop routing traffic if not ready
            readinessProbe:
              httpGet:
                path: /health/ready
                port: 8000
              initialDelaySeconds: 5
              periodSeconds: 10
              failureThreshold: 2
            
            # Environment variables from ConfigMap and Secrets
            envFrom:
            - configMapRef:
                name: app-config
            - secretRef:
                name: app-secrets
          
          # Graceful shutdown: give 35s (> gunicorn's 30s graceful timeout)
          terminationGracePeriodSeconds: 35
"""


# ═════════════════════════════════════════════════════════════════════════════
# 8. Exception Handling Middleware & Sentry
# ═════════════════════════════════════════════════════════════════════════════
"""
THEORY: Centralized Error Handling + Error Reporting

  Every unhandled exception in production should:
  1. Return a clean, consistent JSON error to the client (never raw tracebacks!)
  2. Log the full traceback server-side
  3. Report to Sentry/Datadog for alerting
"""

@app.exception_handler(Exception)
async def global_exception_handler(request: Request, exc: Exception):
    """
    Catches ALL unhandled exceptions. Returns a clean 500 JSON response
    and logs the real error server-side.
    """
    request_id = request.headers.get("X-Request-ID", "unknown")
    
    # Log full traceback (server-side only — client never sees this)
    log.error(
        "unhandled_exception",
        request_id=request_id,
        path=str(request.url),
        error=str(exc),
        traceback=traceback.format_exc(),
    )
    
    # Return clean error to client
    return JSONResponse(
        status_code=500,
        content={
            "error": "internal_server_error",
            "message": "An unexpected error occurred",
            "request_id": request_id,
        },
    )


"""
SENTRY INTEGRATION:
    pip install sentry-sdk[fastapi]

    import sentry_sdk
    from sentry_sdk.integrations.fastapi import FastApiIntegration
    from sentry_sdk.integrations.sqlalchemy import SqlalchemyIntegration

    sentry_sdk.init(
        dsn="https://your-dsn@sentry.io/12345",
        integrations=[
            FastApiIntegration(),
            SqlalchemyIntegration(),
        ],
        traces_sample_rate=0.1,    # Sample 10% of requests for performance monitoring
        environment="production",
    )

  That's it. Sentry auto-captures:
    - Unhandled exceptions (with full context)
    - Slow transactions (performance monitoring)
    - User context, request data, breadcrumbs
"""


# Request ID middleware (ties logs to a specific request)
# NOTE: @app.middleware("http") also uses BaseHTTPMiddleware internally.
# When using middleware + exception handlers together, exceptions from routes
# propagate through the middleware BEFORE reaching the exception handler.
# The correct production pattern is to catch errors IN the middleware itself.

@app.middleware("http")
async def request_id_middleware(request: Request, call_next):
    request_id = request.headers.get("X-Request-ID", str(uuid.uuid4())[:8])
    request.state.request_id = request_id
    try:
        response = await call_next(request)
        response.headers["X-Request-ID"] = request_id
        return response
    except Exception as exc:
        # This IS the production error handling pattern:
        # Middleware catches the error, logs it, returns a clean JSON response.
        log.error(
            "unhandled_exception",
            request_id=request_id,
            path=str(request.url),
            error=str(exc),
        )
        return JSONResponse(
            status_code=500,
            content={
                "error": "internal_server_error",
                "message": "An unexpected error occurred",
                "request_id": request_id,
            },
            headers={"X-Request-ID": request_id},
        )


@app.get("/s8/error")
async def trigger_error():
    """Intentionally raises an error to test the exception handler."""
    raise ValueError("Something broke in the business logic!")


@app.get("/s8/slow")
async def slow_endpoint():
    """Simulates a slow endpoint for tracing/metrics demos."""
    await asyncio.sleep(0.5)
    return {"status": "ok", "delay": "500ms"}


# ═════════════════════════════════════════════════════════════════════════════
# SMOKE TESTS
# ═════════════════════════════════════════════════════════════════════════════

async def run_tests():
    section("Smoke Tests")

    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        # Health checks
        r = await client.get("/health/live")
        assert r.status_code == 200
        print("  ✓ Liveness probe: 200 OK")

        r = await client.get("/health/ready")
        assert r.status_code == 200
        assert r.json()["status"] == "ready"
        print("  ✓ Readiness probe: 200 OK (all checks passed)")

        # Exception handler
        r = await client.get("/s8/error")
        assert r.status_code == 500
        body = r.json()
        assert body["error"] == "internal_server_error"
        assert "request_id" in body
        print(f"  ✓ Exception handler: clean 500 JSON (request_id={body['request_id']})")

        # Request ID propagation
        r = await client.get("/s8/slow", headers={"X-Request-ID": "test-req-123"})
        assert r.headers["X-Request-ID"] == "test-req-123"
        print("  ✓ Request ID middleware: propagated X-Request-ID header")

        # Structured logging demo
        section("1. Structured Logging Demo")
        req_log = log.bind(request_id="abc-123", user="alice")
        req_log.info("order_created", order_id=456, amount=99.99)
        req_log.info("payment_processed", order_id=456, provider="stripe")
        print("  ✓ Every log line includes request_id + user context automatically")


def main():
    print("═" * 60)
    print("  MOD-10: Observability & Production Ops")
    print("═" * 60)
    asyncio.run(run_tests())
    print("\n" + "═" * 60)
    print("  MOD-10 Complete! Key takeaways:")
    print("  • structlog: JSON logs + contextvars for automatic request_id binding")
    print("  • OpenTelemetry: distributed tracing across microservices (Jaeger/Tempo)")
    print("  • Prometheus: request count, duration histograms, custom counters")
    print("  • Health checks: /live (always 200) vs /ready (check DB/Redis)")
    print("  • Graceful shutdown: lifespan context manager, not @app.on_event")
    print("  • Docker: multi-stage build + gunicorn -k uvicorn.workers.UvicornWorker")
    print("  • K8s: liveness/readiness probes, resource limits, rolling updates")
    print("  • Sentry: pip install sentry-sdk[fastapi] + sentry_sdk.init()")
    print("═" * 60)


if __name__ == "__main__":
    main()
