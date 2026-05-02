"""
══════════════════════════════════════════════════════════════════════════════
MOD-02 · FastAPI Architecture & ASGI Deep Dive
FastAPI Mastery Curriculum — Foundation Phase

Topics (8/8 from curriculum):
  1. ASGI protocol: scope, receive, send — raw implementation
  2. Starlette as FastAPI's foundation — what FastAPI adds
  3. Request lifecycle: how a request flows end-to-end
  4. Router, APIRouter, mounts, sub-applications
  5. Path parameters, query params, body — parsing internals
  6. Response classes: JSONResponse, StreamingResponse, FileResponse
  7. Status codes, custom headers, cookies
  8. OpenAPI schema generation mechanics

Run: .venv/bin/python3 mod02_asgi_fastapi_arch.py
══════════════════════════════════════════════════════════════════════════════
"""

from __future__ import annotations

import asyncio
import json
from typing import Annotated, Any, Awaitable, Callable

import httpx
from fastapi import (
    APIRouter,
    Cookie,
    FastAPI,
    Header,
    Path,
    Query,
    Request,
    Response,
)
from fastapi.responses import FileResponse, JSONResponse, StreamingResponse
from pydantic import BaseModel, Field


def section(title: str):
    print(f"\n{'─'*60}\n  {title}\n{'─'*60}")


# ═════════════════════════════════════════════════════════════════════════════
# 1. ASGI Protocol: scope, receive, send — Raw Implementation
# ═════════════════════════════════════════════════════════════════════════════
"""
THEORY: What is ASGI and Why FastAPI Uses It

  ASGI (Asynchronous Server Gateway Interface) is the async successor to WSGI.
  An ASGI app is a single async callable with this exact signature:

    async def app(scope: dict, receive: Callable, send: Callable) -> None

  The three arguments:

  ┌──────────┬──────────────────────────────────────────────────────────────┐
  │ scope    │ A dict with connection metadata. For HTTP:                  │
  │          │   type: "http"                                              │
  │          │   method: "GET" / "POST" / ...                              │
  │          │   path: "/users/1"                                          │
  │          │   query_string: b"page=2"                                   │
  │          │   headers: [(b"host", b"example.com"), ...]                 │
  │          │   root_path: "" (set by reverse proxy)                      │
  ├──────────┼──────────────────────────────────────────────────────────────┤
  │ receive  │ Async callable — pull messages from the client:             │
  │          │   {"type": "http.request", "body": b"...", "more_body": F}  │
  │          │   {"type": "http.disconnect"}                               │
  ├──────────┼──────────────────────────────────────────────────────────────┤
  │ send     │ Async callable — push messages to the client:               │
  │          │   {"type": "http.response.start", "status": 200, "headers"} │
  │          │   {"type": "http.response.body", "body": b"..."}            │
  └──────────┴──────────────────────────────────────────────────────────────┘

  KEY INSIGHT: FastAPI IS just an ASGI app. When Uvicorn receives a TCP
  connection, it parses HTTP, builds a scope dict, and calls:
    await app(scope, receive, send)
  FastAPI then routes, validates, calls your handler, serializes, and sends.
"""

async def raw_asgi_app(
    scope: dict[str, Any],
    receive: Callable[[], Awaitable[dict[str, Any]]],
    send: Callable[[dict[str, Any]], Awaitable[None]],
) -> None:
    """A pure ASGI application without any framework — 15 lines of Python."""
    if scope["type"] != "http":
        return

    # Read the request body (for POST/PUT)
    body = b""
    while True:
        message = await receive()
        body += message.get("body", b"")
        if not message.get("more_body"):
            break

    # Build response
    response_body = json.dumps({
        "message": "Hello from pure ASGI!",
        "method": scope["method"],
        "path": scope["path"],
        "body_length": len(body),
    }).encode()

    # Send response headers (http.response.start)
    await send({
        "type": "http.response.start",
        "status": 200,
        "headers": [
            (b"content-type", b"application/json"),
            (b"content-length", str(len(response_body)).encode()),
        ],
    })

    # Send response body (http.response.body)
    await send({
        "type": "http.response.body",
        "body": response_body,
    })


# ═════════════════════════════════════════════════════════════════════════════
# 2. Starlette as FastAPI's Foundation — What FastAPI Adds
# ═════════════════════════════════════════════════════════════════════════════
"""
THEORY: FastAPI = Starlette + Pydantic + DI + OpenAPI

  FastAPI inherits from Starlette (class FastAPI(Starlette)).
  Here's exactly what each layer provides:

  ┌─────────────────────────────────────────────────────────────────────────┐
  │ STARLETTE provides:                                                    │
  │   • Routing (Router, Route, Mount)                                     │
  │   • Request / Response objects                                         │
  │   • Middleware infrastructure                                          │
  │   • WebSocket support                                                  │
  │   • Static files, templating                                           │
  │   • TestClient                                                         │
  │   • Background tasks                                                   │
  │   • Exception handlers                                                 │
  ├─────────────────────────────────────────────────────────────────────────┤
  │ FASTAPI adds ON TOP of Starlette:                                      │
  │   • Automatic request validation (via Pydantic)                        │
  │   • Automatic response serialization (via Pydantic)                    │
  │   • Dependency injection system (Depends)                              │
  │   • OpenAPI schema generation (Swagger UI + ReDoc)                     │
  │   • Annotated parameter extraction (Path, Query, Body, Header, Cookie) │
  │   • response_model for output validation and filtering                 │
  └─────────────────────────────────────────────────────────────────────────┘

  You can use pure Starlette for simpler apps. You choose FastAPI when you
  need validation, auto-docs, and dependency injection.

  PROOF: FastAPI IS Starlette:
    from fastapi import FastAPI
    from starlette.applications import Starlette
    
    app = FastAPI()
    assert isinstance(app, Starlette)  # True!
"""


# ═════════════════════════════════════════════════════════════════════════════
# 3. Request Lifecycle: How a Request Flows End-to-End
# ═════════════════════════════════════════════════════════════════════════════
"""
THEORY: The Full Request Journey

  1. TCP Connection arrives at Uvicorn
  2. Uvicorn parses HTTP/1.1 or HTTP/2 → builds ASGI scope dict
  3. Uvicorn calls: await app(scope, receive, send)
  4. FastAPI's middleware stack processes the request (outermost → innermost)
  5. FastAPI's Router matches the path → finds the route handler
  6. FastAPI resolves the DEPENDENCY GRAPH:
     a. Inspect handler signature
     b. For each Depends() parameter, recursively resolve its dependencies
     c. Run generator deps: code BEFORE yield (setup)
     d. Inject resolved values into handler
  7. FastAPI VALIDATES the request:
     a. Path params: type-coerced and validated
     b. Query params: same
     c. Request body: parsed as JSON → validated against Pydantic model
     d. Headers, cookies: extracted and validated
  8. Handler runs → returns data
  9. FastAPI SERIALIZES the response:
     a. If response_model set → validate + filter output via Pydantic
     b. Else → json.dumps(return_value) via JSONResponse
  10. Generator deps: code AFTER yield runs (teardown/cleanup)
  11. Middleware stack runs in reverse (innermost → outermost)
  12. Uvicorn writes HTTP response bytes to the socket

  ENTIRE FLOW for a typical request takes < 1ms of framework overhead.
"""

app = FastAPI(
    title="MOD-02: FastAPI Architecture & ASGI Deep Dive",
    description="Deep dive into ASGI protocol, Starlette foundation, routing",
    version="1.0.0",
)


@app.get("/s3/lifecycle")
async def inspect_lifecycle(request: Request):
    """Shows the raw ASGI scope — everything Uvicorn passes to FastAPI."""
    return {
        "method": request.method,
        "url": str(request.url),
        "path_params": request.path_params,
        "query_params": dict(request.query_params),
        "client_ip": request.client.host if request.client else None,
        "headers_count": len(request.headers),
        # The scope IS the raw ASGI scope dict
        "asgi_scope_type": request.scope["type"],
        "asgi_scope_keys": sorted(request.scope.keys()),
    }


# ═════════════════════════════════════════════════════════════════════════════
# 4. Router, APIRouter, Mounts, Sub-Applications
# ═════════════════════════════════════════════════════════════════════════════
"""
THEORY: Organizing a Large FastAPI Application

  APIRouter is FastAPI's tool for splitting your app across modules.
  Each router is a self-contained set of routes with its own prefix and tags.

  File structure for a production app:
    app/
      __init__.py
      main.py              → creates app, includes routers
      routers/
        __init__.py
        users.py            → users_router = APIRouter(prefix="/users")
        orders.py           → orders_router = APIRouter(prefix="/orders")
        admin.py            → admin_router = APIRouter(prefix="/admin")

  Mount vs Include:
    app.include_router(router)   → MERGES routes into the main app
                                    (same middleware stack, same OpenAPI schema)
    app.mount("/sub", sub_app)   → MOUNTS a separate ASGI app
                                    (isolated middleware, separate OpenAPI schema)
"""

users_router = APIRouter(prefix="/users", tags=["Users"])

_fake_users = [
    {"id": 1, "name": "Alice", "email": "alice@example.com"},
    {"id": 2, "name": "Bob", "email": "bob@example.com"},
]

@users_router.get("/")
async def list_users():
    """List all users — served under /users/ due to the prefix."""
    return _fake_users

@users_router.get("/{user_id}")
async def get_user(user_id: int):
    """Path param automatically validated as int."""
    for user in _fake_users:
        if user["id"] == user_id:
            return user
    return JSONResponse(status_code=404, content={"detail": "User not found"})

app.include_router(users_router)

# Sub-application: completely isolated ASGI app
sub_app = FastAPI(title="Admin Sub-App", docs_url="/docs")

@sub_app.get("/status")
async def sub_status():
    return {"service": "admin", "status": "running"}

# Mount as a sub-application (separate OpenAPI schema at /admin/docs)
app.mount("/admin", sub_app)

# Mount our raw ASGI app (no framework!)
app.mount("/raw", raw_asgi_app)


# ═════════════════════════════════════════════════════════════════════════════
# 5. Path Parameters, Query Params, Body — Parsing Internals
# ═════════════════════════════════════════════════════════════════════════════
"""
THEORY: How FastAPI Determines Where to Extract Each Parameter

  FastAPI inspects the function signature and uses these rules:

  ┌─────────────────────────────────────────────────────────────────────────┐
  │ If the parameter name matches a {path_variable}  → Path parameter     │
  │ If the type is a Pydantic BaseModel              → Request body (JSON)│
  │ If annotated with Body(...)                       → Request body      │
  │ If annotated with Header(...)                     → HTTP header        │
  │ If annotated with Cookie(...)                     → HTTP cookie        │
  │ Otherwise (simple types like str, int, float)     → Query parameter   │
  └─────────────────────────────────────────────────────────────────────────┘

  Path() and Query() add validation constraints:
    Path(ge=1, le=1000)          → must be between 1 and 1000
    Query(min_length=1, regex=)  → string constraints
"""

class ItemCreate(BaseModel):
    """Pydantic model → automatically parsed from JSON body."""
    name: str = Field(min_length=1, max_length=100)
    price: float = Field(gt=0)
    tags: list[str] = Field(default_factory=list)

@app.post("/s5/items/{category}")
async def create_item(
    category: Annotated[str, Path(description="Item category", min_length=1)],
    item: ItemCreate,                                       # Body (Pydantic model)
    featured: bool = Query(False, description="Mark as featured"),
    user_agent: str | None = Header(None),                  # HTTP header
    session_id: str | None = Cookie(None),                  # HTTP cookie
):
    """
    Demonstrates all parameter extraction sources in one endpoint:
    - category: from URL path
    - item: from JSON request body
    - featured: from query string
    - user_agent: from HTTP headers
    - session_id: from cookies
    """
    return {
        "source_path": category,
        "source_body": item.model_dump(),
        "source_query": featured,
        "source_header": user_agent,
        "source_cookie": session_id,
    }


# ═════════════════════════════════════════════════════════════════════════════
# 6. Response Classes: JSONResponse, StreamingResponse, FileResponse
# ═════════════════════════════════════════════════════════════════════════════
"""
THEORY: FastAPI Response Types

  By default, FastAPI wraps your return value in JSONResponse.
  For other response types, return a Response object directly.

  ┌─────────────────────────┬──────────────────────────────────────────────┐
  │ JSONResponse            │ Default. Serializes dict/list to JSON.      │
  │ HTMLResponse            │ Returns HTML with text/html content type.   │
  │ PlainTextResponse       │ Returns plain text.                         │
  │ StreamingResponse       │ Streams data chunk by chunk (async gen).    │
  │                         │ Perfect for: large files, SSE, LLM output. │
  │ FileResponse            │ Efficient file download. Sets Content-      │
  │                         │ Disposition header. Uses sendfile on Linux. │
  │ RedirectResponse        │ HTTP redirect (301/302/307).                │
  │ Response                │ Raw response with any content type.         │
  └─────────────────────────┴──────────────────────────────────────────────┘
"""

@app.get("/s6/json")
async def json_response():
    """Custom JSONResponse with explicit status code and headers."""
    return JSONResponse(
        content={"message": "Custom headers applied"},
        status_code=201,
        headers={"X-Custom-Header": "FastAPI-Mastery"},
    )

async def data_streamer():
    """Async generator — each yield sends a chunk to the client immediately."""
    for i in range(5):
        yield f"chunk {i}\n".encode()
        await asyncio.sleep(0.05)

@app.get("/s6/stream")
async def stream_response():
    """StreamingResponse sends chunks as they're generated — no buffering."""
    return StreamingResponse(data_streamer(), media_type="text/plain")


# ═════════════════════════════════════════════════════════════════════════════
# 7. Status Codes, Custom Headers, Cookies
# ═════════════════════════════════════════════════════════════════════════════
"""
THEORY: Dynamic Response Modification

  FastAPI provides two ways to set response metadata:

  1. STATIC (in decorator):
     @app.post("/items/", status_code=201)
     → Sets the default status code (used in OpenAPI docs too)

  2. DYNAMIC (via Response parameter):
     async def handler(response: Response):
         response.status_code = 201
         response.headers["X-Custom"] = "value"
         response.set_cookie("key", "value", httponly=True)
     → Modify at runtime based on logic

  Cookie security flags:
    httponly=True  → JavaScript can't access (prevents XSS theft)
    secure=True   → Only sent over HTTPS
    samesite="lax" → Prevents CSRF (browser won't send cross-origin)
"""

@app.post("/s7/create", status_code=201)
async def create_resource(response: Response):
    """Demonstrates dynamic response modification."""
    response.set_cookie(
        key="session_token",
        value="abc123",
        httponly=True,    # JS can't read this cookie
        secure=False,     # Set True in production (HTTPS only)
        samesite="lax",   # CSRF protection
        max_age=3600,     # Expires in 1 hour
    )
    response.headers["X-Resource-ID"] = "res-42"
    response.headers["X-Audit-Log"] = "resource_created"
    return {"status": "created", "id": 42}


# ═════════════════════════════════════════════════════════════════════════════
# 8. OpenAPI Schema Generation Mechanics
# ═════════════════════════════════════════════════════════════════════════════
"""
THEORY: How FastAPI Generates OpenAPI Schemas

  Every time you define a route, FastAPI:
  1. Inspects the function signature (type hints, defaults, Depends)
  2. Extracts Pydantic models for request body and response
  3. Builds an OpenAPI 3.1 schema (JSON document)
  4. Serves it at GET /openapi.json

  Swagger UI (/docs) and ReDoc (/redoc) are JavaScript apps that read
  /openapi.json and render interactive documentation.

  You control the schema with:
    @app.get("/users", response_model=UserRead, tags=["Users"],
             summary="List users", description="Returns paginated users",
             responses={404: {"description": "Not found"}})

  response_model is critical for security:
    - It filters the output through a Pydantic model
    - Fields NOT in the model are EXCLUDED from the response
    - This prevents leaking internal fields (password_hash, etc.)
"""

class UserResponse(BaseModel):
    id: int
    name: str
    email: str

@app.get(
    "/s8/users/{user_id}",
    response_model=UserResponse,
    tags=["Users"],
    summary="Get user by ID",
    description="Returns user details. Internal fields are filtered by response_model.",
    responses={
        200: {"description": "User found"},
        404: {"description": "User not found"},
    },
)
async def get_user_with_schema(user_id: int):
    """
    response_model=UserResponse means:
    1. OpenAPI docs show the UserResponse schema
    2. The actual response is filtered through UserResponse
    3. Any extra fields (like password_hash) are EXCLUDED
    """
    # Simulate returning extra fields that should NOT be in the response
    return {
        "id": user_id,
        "name": "Alice",
        "email": "alice@example.com",
        "password_hash": "THIS_SHOULD_NOT_APPEAR",  # Filtered out by response_model!
        "internal_notes": "ALSO FILTERED OUT",
    }


# ═════════════════════════════════════════════════════════════════════════════
# SMOKE TESTS
# ═════════════════════════════════════════════════════════════════════════════

async def run_tests():
    from starlette.applications import Starlette

    section("Smoke Tests")

    # ── Section 2: Starlette foundation ────────────────────────────────────
    assert isinstance(app, Starlette), "FastAPI should be a Starlette subclass"
    print("  ✓ S2: FastAPI IS a Starlette instance (isinstance check passes)")

    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:

        # ── Section 1: Raw ASGI ───────────────────────────────────────────
        # Raw ASGI is mounted at /raw, but httpx + mount doesn't work cleanly.
        # Test the raw app directly:
        print("\n  Raw ASGI app test:")
        response_data = {}
        async def fake_receive():
            return {"type": "http.request", "body": b"", "more_body": False}
        sent_messages = []
        async def fake_send(msg):
            sent_messages.append(msg)
        await raw_asgi_app(
            {"type": "http", "method": "GET", "path": "/test", "query_string": b""},
            fake_receive,
            fake_send,
        )
        assert sent_messages[0]["status"] == 200
        body = json.loads(sent_messages[1]["body"])
        assert body["message"] == "Hello from pure ASGI!"
        print(f"  ✓ S1: Raw ASGI app works — {body['message']}")

        # ── Section 3: Request lifecycle ──────────────────────────────────
        r = await client.get("/s3/lifecycle?page=2")
        assert r.status_code == 200
        data = r.json()
        assert data["asgi_scope_type"] == "http"
        assert "page" in data["query_params"]
        print(f"  ✓ S3: Request lifecycle — scope type={data['asgi_scope_type']}, {len(data['asgi_scope_keys'])} scope keys")

        # ── Section 4: Router + sub-applications ─────────────────────────
        r = await client.get("/users/")
        assert r.status_code == 200
        assert len(r.json()) == 2
        print(f"  ✓ S4: APIRouter — /users/ returns {len(r.json())} users")

        r = await client.get("/users/1")
        assert r.json()["name"] == "Alice"
        print(f"  ✓ S4: Path param — /users/1 returns Alice")

        r = await client.get("/users/999")
        assert r.status_code == 404
        print(f"  ✓ S4: Not found — /users/999 returns 404")

        # ── Section 5: Parameter parsing ──────────────────────────────────
        r = await client.post(
            "/s5/items/electronics?featured=true",
            json={"name": "Widget", "price": 29.99, "tags": ["new"]},
            headers={"User-Agent": "TestBot/1.0"},
        )
        assert r.status_code == 200
        data = r.json()
        assert data["source_path"] == "electronics"
        assert data["source_body"]["name"] == "Widget"
        assert data["source_query"] is True
        print(f"  ✓ S5: All param sources — path={data['source_path']}, body={data['source_body']['name']}, query={data['source_query']}")

        # Validation: bad body
        r = await client.post(
            "/s5/items/test",
            json={"name": "", "price": -1},  # Both invalid
        )
        assert r.status_code == 422
        print(f"  ✓ S5: Validation — invalid body returns 422")

        # ── Section 6: Response classes ───────────────────────────────────
        r = await client.get("/s6/json")
        assert r.status_code == 201
        assert r.headers["x-custom-header"] == "FastAPI-Mastery"
        print(f"  ✓ S6: JSONResponse — 201 with custom header")

        r = await client.get("/s6/stream")
        assert r.status_code == 200
        chunks = r.text.strip().split("\n")
        assert len(chunks) == 5
        print(f"  ✓ S6: StreamingResponse — received {len(chunks)} chunks")

        # ── Section 7: Status codes + cookies ─────────────────────────────
        r = await client.post("/s7/create")
        assert r.status_code == 201
        assert "x-resource-id" in r.headers
        assert "session_token" in r.headers.get("set-cookie", "")
        print(f"  ✓ S7: Dynamic response — 201, cookie set, custom headers")

        # ── Section 8: OpenAPI schema ─────────────────────────────────────
        r = await client.get("/openapi.json")
        assert r.status_code == 200
        schema = r.json()
        assert "openapi" in schema
        assert schema["info"]["title"] == "MOD-02: FastAPI Architecture & ASGI Deep Dive"
        paths = list(schema["paths"].keys())
        print(f"  ✓ S8: OpenAPI schema — {len(paths)} paths documented")

        # response_model filtering test
        r = await client.get("/s8/users/1")
        assert r.status_code == 200
        data = r.json()
        assert "password_hash" not in data, "response_model should filter password_hash!"
        assert "internal_notes" not in data, "response_model should filter internal_notes!"
        assert data["name"] == "Alice"
        print(f"  ✓ S8: response_model filtering — password_hash excluded from response")


def main():
    print("═" * 60)
    print("  MOD-02: FastAPI Architecture & ASGI Deep Dive")
    print("═" * 60)
    asyncio.run(run_tests())
    print("\n" + "═" * 60)
    print("  MOD-02 Complete! Key takeaways:")
    print("  • ASGI = async def app(scope, receive, send) — that's the entire protocol")
    print("  • FastAPI IS Starlette (isinstance check proves it)")
    print("  • Starlette: routing, middleware, Request/Response")
    print("  • FastAPI adds: validation, DI, OpenAPI generation")
    print("  • Parameter source is determined by type hint + annotation")
    print("  • StreamingResponse: async generator for chunked delivery")
    print("  • response_model: filters output (prevents leaking internal fields)")
    print("  • /openapi.json auto-generated from your type hints + decorators")
    print("═" * 60)


if __name__ == "__main__":
    main()
