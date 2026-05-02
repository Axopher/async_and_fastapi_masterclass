"""
══════════════════════════════════════════════════════════════════════════════
MOD-05 · Middleware, Security & Auth
FastAPI Mastery Curriculum — Intermediate Phase
══════════════════════════════════════════════════════════════════════════════

Run: .venv/bin/python3 mod05_middleware_auth.py
"""

from __future__ import annotations

import asyncio
import time
import uuid
from collections import defaultdict
from datetime import datetime, timedelta, timezone
from typing import Annotated, Any

import bcrypt
import httpx
from fastapi import Depends, FastAPI, HTTPException, Request, Response, status
from fastapi.middleware.cors import CORSMiddleware
from fastapi.middleware.trustedhost import TrustedHostMiddleware
from fastapi.responses import JSONResponse
from fastapi.security import OAuth2PasswordBearer, OAuth2PasswordRequestForm
from jose import JWTError, jwt


def section(title: str):
    print(f"\n{'─'*60}\n  {title}\n{'─'*60}")


# ─────────────────────────────────────────────────────────────────────────────
# SECTION 1: Middleware Execution Order & the ASGI Chain
# ─────────────────────────────────────────────────────────────────────────────
"""
THEORY:
  Middleware wraps the entire application. Each middleware is an ASGI app
  that wraps the next one — forming a chain (sometimes called "onion model").

  add_middleware() registers in LIFO order — last added runs first on REQUEST.
  The order is reversed on RESPONSE.

  Request flow:
    Client → Middleware C → Middleware B → Middleware A → Route Handler
  Response flow:
    Route Handler → Middleware A → Middleware B → Middleware C → Client

  Example: app.add_middleware(A), then app.add_middleware(B), then add(C)
    Request:  C → B → A → route
    Response: route → A → B → C

  CRITICAL: Middleware order matters — auth before rate limiting, 
  CORS outermost (so preflight OPTIONS requests are handled first).
"""

app = FastAPI(title="MOD-05: Middleware & Auth")


# ─────────────────────────────────────────────────────────────────────────────
# SECTION 2: Custom Middleware — Class-Based & Function-Based
# ─────────────────────────────────────────────────────────────────────────────

# ── 2a. Class-Based Middleware (BaseHTTPMiddleware) ──────────────────────────
from starlette.middleware.base import BaseHTTPMiddleware

class TimingMiddleware(BaseHTTPMiddleware):
    """Measures and logs request processing time."""
    async def dispatch(self, request: Request, call_next) -> Response:
        start = time.perf_counter()
        response = await call_next(request)
        duration_ms = (time.perf_counter() - start) * 1000
        response.headers["X-Process-Time-Ms"] = f"{duration_ms:.2f}"
        return response


class RequestIDMiddleware(BaseHTTPMiddleware):
    """Assigns a unique ID to every request for tracing."""
    async def dispatch(self, request: Request, call_next) -> Response:
        request_id = str(uuid.uuid4())
        # Attach to request state so route handlers can access it
        request.state.request_id = request_id
        response = await call_next(request)
        response.headers["X-Request-ID"] = request_id
        return response


# ── 2b. Pure ASGI Middleware (faster, no BaseHTTPMiddleware overhead) ─────────
class RawASGIMiddleware:
    """
    Pure ASGI middleware — no abstraction overhead.
    BaseHTTPMiddleware has a known issue with streaming responses;
    pure ASGI middleware avoids this.
    """
    def __init__(self, app):
        self.app = app

    async def __call__(self, scope, receive, send):
        if scope["type"] == "http":
            # Inject a custom header on every response
            async def send_with_header(message):
                if message["type"] == "http.response.start":
                    headers = list(message.get("headers", []))
                    headers.append((b"x-powered-by", b"FastAPI-Mastery"))
                    message = {**message, "headers": headers}
                await send(message)
            await self.app(scope, receive, send_with_header)
        else:
            await self.app(scope, receive, send)


# Register middleware — remember: LIFO on request
app.add_middleware(TimingMiddleware)       # runs 2nd on request (inner)
app.add_middleware(RequestIDMiddleware)   # runs 1st on request (outer)
app.add_middleware(                        # outermost — handles CORS preflight
    CORSMiddleware,
    allow_origins=["http://localhost:3000", "https://myapp.com"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

# Mount pure ASGI middleware (wraps the entire app)
app.add_middleware(TrustedHostMiddleware, allowed_hosts=["*"])  # restrict in prod


@app.get("/s2/middleware-demo")
async def middleware_demo(request: Request):
    return {
        "request_id": getattr(request.state, "request_id", None),
        "message": "Check response headers for X-Process-Time-Ms and X-Request-ID",
    }


# ─────────────────────────────────────────────────────────────────────────────
# SECTION 3: JWT — Signing, Verifying, Refresh Token Rotation
# ─────────────────────────────────────────────────────────────────────────────
"""
THEORY:
  JWT (JSON Web Token) = header.payload.signature (base64url encoded)

  - Stateless: server doesn't store tokens — all info is in the token itself
  - Signed with a secret (HMAC-SHA256) or private key (RS256 for public APIs)
  - Access token: short-lived (15min), used for API calls
  - Refresh token: long-lived (7 days), used ONLY to get new access tokens
  - Rotation: each refresh issues a NEW refresh token and invalidates the old

  Security rules:
    1. Never put sensitive data in JWT payload (it's base64, not encrypted)
    2. Always verify the signature AND expiry
    3. Use HTTPS — JWT in Authorization header is exposed in logs if HTTP
    4. Rotate refresh tokens to detect token theft
"""

# In production: use secrets.token_urlsafe(32) and store in .env
SECRET_KEY = "dev-secret-change-this-in-production-use-env-var"
ALGORITHM = "HS256"
ACCESS_TOKEN_EXPIRE_MINUTES = 15
REFRESH_TOKEN_EXPIRE_DAYS = 7

oauth2_scheme = OAuth2PasswordBearer(tokenUrl="/s3/token")

def hash_password(plain: str) -> str:
    return bcrypt.hashpw(plain.encode(), bcrypt.gensalt()).decode()

def verify_password(plain: str, hashed: str) -> bool:
    return bcrypt.checkpw(plain.encode(), hashed.encode())

# Fake user database (passwords pre-hashed at import time)
FAKE_USERS_DB: dict[str, dict] = {
    "alice": {
        "username": "alice",
        "hashed_password": hash_password("secret"),
        "email": "alice@example.com",
        "roles": ["user", "admin"],
        "disabled": False,
    },
    "bob": {
        "username": "bob",
        "hashed_password": hash_password("password"),
        "email": "bob@example.com",
        "roles": ["user"],
        "disabled": False,
    },
}

# Fake refresh token store (use Redis in production)
_refresh_tokens: dict[str, str] = {}   # token → username




def create_token(data: dict, expires_delta: timedelta) -> str:
    payload = data.copy()
    payload["exp"] = datetime.now(timezone.utc) + expires_delta
    payload["iat"] = datetime.now(timezone.utc)
    payload["jti"] = str(uuid.uuid4())
    return jwt.encode(payload, SECRET_KEY, algorithm=ALGORITHM)


def create_access_token(username: str, roles: list[str]) -> str:
    return create_token(
        {"sub": username, "roles": roles, "type": "access"},
        timedelta(minutes=ACCESS_TOKEN_EXPIRE_MINUTES),
    )


def create_refresh_token(username: str) -> str:
    token = create_token(
        {"sub": username, "type": "refresh"},
        timedelta(days=REFRESH_TOKEN_EXPIRE_DAYS),
    )
    _refresh_tokens[token] = username
    return token


async def get_current_user(token: Annotated[str, Depends(oauth2_scheme)]) -> dict:
    """Dependency: validates JWT and returns the user dict."""
    credentials_exc = HTTPException(
        status_code=status.HTTP_401_UNAUTHORIZED,
        detail="Could not validate credentials",
        headers={"WWW-Authenticate": "Bearer"},
    )
    try:
        payload = jwt.decode(token, SECRET_KEY, algorithms=[ALGORITHM])
        username: str = payload.get("sub", "")
        token_type: str = payload.get("type", "")
        if not username or token_type != "access":
            raise credentials_exc
    except JWTError:
        raise credentials_exc

    user = FAKE_USERS_DB.get(username)
    if not user or user["disabled"]:
        raise credentials_exc
    return user


CurrentUser = Annotated[dict, Depends(get_current_user)]


@app.post("/s3/token")
async def login(form: Annotated[OAuth2PasswordRequestForm, Depends()]):
    """
    OAuth2 password flow — returns access + refresh tokens.
    In production: also set refresh token in httpOnly cookie.
    """
    user = FAKE_USERS_DB.get(form.username)
    if not user or not verify_password(form.password, user["hashed_password"]):
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Incorrect username or password",
            headers={"WWW-Authenticate": "Bearer"},
        )
    access_token = create_access_token(user["username"], user["roles"])
    refresh_token = create_refresh_token(user["username"])
    return {
        "access_token": access_token,
        "refresh_token": refresh_token,
        "token_type": "bearer",
        "expires_in": ACCESS_TOKEN_EXPIRE_MINUTES * 60,
    }


@app.post("/s3/refresh")
async def refresh_tokens(refresh_token: str):
    """
    Refresh token rotation — invalidates old token, issues new pair.
    This pattern detects token theft: if a stolen token is used after
    rotation, the legitimate user's token will already be invalidated.
    """
    username = _refresh_tokens.pop(refresh_token, None)  # invalidate old token
    if not username:
        raise HTTPException(status_code=401, detail="Invalid refresh token")

    try:
        payload = jwt.decode(refresh_token, SECRET_KEY, algorithms=[ALGORITHM])
        if payload.get("type") != "refresh":
            raise HTTPException(status_code=401, detail="Not a refresh token")
    except JWTError:
        raise HTTPException(status_code=401, detail="Expired or invalid refresh token")

    user = FAKE_USERS_DB[username]
    new_access = create_access_token(username, user["roles"])
    new_refresh = create_refresh_token(username)  # new refresh token
    return {"access_token": new_access, "refresh_token": new_refresh, "token_type": "bearer"}


@app.get("/s3/me")
async def get_me(user: CurrentUser):
    return {"username": user["username"], "email": user["email"], "roles": user["roles"]}


# ─────────────────────────────────────────────────────────────────────────────
# SECTION 4: Security Scopes & Role-Based Access Control (RBAC)
# ─────────────────────────────────────────────────────────────────────────────
"""
THEORY:
  FastAPI has a built-in SecurityScopes mechanism, but for most apps
  a simple role-check dependency is cleaner and easier to reason about.

  Pattern: create a require_role(role) factory that returns a dependency.
  The dependency checks the current user's roles and raises 403 if missing.
"""

from fastapi.security import SecurityScopes

def require_roles(*required_roles: str):
    """
    Dependency factory — returns a dep that checks roles.
    Usage: Depends(require_roles("admin"))
    """
    async def check_roles(user: CurrentUser) -> dict:
        user_roles = set(user.get("roles", []))
        if not set(required_roles).issubset(user_roles):
            raise HTTPException(
                status_code=status.HTTP_403_FORBIDDEN,
                detail=f"Requires roles: {required_roles}",
            )
        return user
    return check_roles


@app.get("/s4/admin-only")
async def admin_only(user: Annotated[dict, Depends(require_roles("admin"))]):
    return {"message": f"Welcome admin {user['username']}"}


@app.get("/s4/user-area")
async def user_area(user: Annotated[dict, Depends(require_roles("user"))]):
    return {"message": f"Welcome {user['username']}"}


# ─────────────────────────────────────────────────────────────────────────────
# SECTION 5: API Key Auth & Basic Auth
# ─────────────────────────────────────────────────────────────────────────────

from fastapi.security import APIKeyHeader, HTTPBasic, HTTPBasicCredentials
import secrets

api_key_header = APIKeyHeader(name="X-API-Key", auto_error=True)
http_basic = HTTPBasic()

VALID_API_KEYS = {"prod-key-abc123", "dev-key-xyz789"}


async def verify_api_key(api_key: Annotated[str, Depends(api_key_header)]) -> str:
    """Use secrets.compare_digest — prevents timing attacks."""
    for valid_key in VALID_API_KEYS:
        if secrets.compare_digest(api_key, valid_key):
            return api_key
    raise HTTPException(status_code=403, detail="Invalid API key")


def verify_basic_auth(credentials: Annotated[HTTPBasicCredentials, Depends(http_basic)]) -> str:
    """Basic auth — only for internal tools, never for public APIs."""
    correct_user = secrets.compare_digest(credentials.username, "admin")
    correct_pass = secrets.compare_digest(credentials.password, "admin123")
    if not (correct_user and correct_pass):
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Invalid credentials",
            headers={"WWW-Authenticate": "Basic"},
        )
    return credentials.username


@app.get("/s5/api-key-protected")
async def api_key_route(key: Annotated[str, Depends(verify_api_key)]):
    return {"message": "authenticated via API key", "key_prefix": key[:8] + "..."}


@app.get("/s5/basic-auth")
async def basic_auth_route(username: Annotated[str, Depends(verify_basic_auth)]):
    return {"message": f"basic auth ok — user: {username}"}


# ─────────────────────────────────────────────────────────────────────────────
# SECTION 6: Rate Limiting Middleware (custom, no slowapi)
# ─────────────────────────────────────────────────────────────────────────────
"""
THEORY:
  Sliding window rate limiter:
    - Track timestamps of requests per client
    - On each request, evict timestamps older than the window
    - If remaining slots == 0 → 429 Too Many Requests

  In production: use Redis for distributed rate limiting across workers.
  The pattern below is correct for single-process deployments.
"""

class SlidingWindowRateLimiter(BaseHTTPMiddleware):
    def __init__(self, app, max_requests: int, window_seconds: int):
        super().__init__(app)
        self.max_requests = max_requests
        self.window = window_seconds
        self._store: dict[str, list[float]] = defaultdict(list)

    async def dispatch(self, request: Request, call_next) -> Response:
        # Use IP + path as key (per-endpoint limiting)
        client_ip = request.client.host if request.client else "unknown"
        key = f"{client_ip}:{request.url.path}"
        now = time.time()

        # Evict old timestamps outside the window
        self._store[key] = [t for t in self._store[key] if now - t < self.window]

        if len(self._store[key]) >= self.max_requests:
            retry_after = int(self.window - (now - self._store[key][0]))
            return JSONResponse(
                {"detail": f"Rate limit exceeded. Retry after {retry_after}s"},
                status_code=429,
                headers={"Retry-After": str(retry_after)},
            )

        self._store[key].append(now)
        response = await call_next(request)
        response.headers["X-RateLimit-Remaining"] = str(
            self.max_requests - len(self._store[key])
        )
        return response


# Apply rate limiter: 100 requests per 60 seconds
app.add_middleware(SlidingWindowRateLimiter, max_requests=100, window_seconds=60)


@app.get("/s6/rate-limited")
async def rate_limited_route():
    return {"message": "Check X-RateLimit-Remaining header"}


# ─────────────────────────────────────────────────────────────────────────────
# SECTION 7: Global Exception Handler Middleware
# ─────────────────────────────────────────────────────────────────────────────
"""
THEORY:
  FastAPI has two layers for error handling:
    1. @app.exception_handler(ExcType) — handles specific exception types
    2. Middleware — catches EVERYTHING including unhandled exceptions

  Best practice: use exception_handler for known errors (ValidationError,
  HTTPException), and middleware for unexpected errors (500s) + logging.
"""

from fastapi.exceptions import RequestValidationError
from starlette.exceptions import HTTPException as StarletteHTTPException

@app.exception_handler(StarletteHTTPException)
async def http_exception_handler(request: Request, exc: StarletteHTTPException):
    """Standardized error response shape for all HTTP errors."""
    return JSONResponse(
        status_code=exc.status_code,
        content={
            "error": {
                "code": exc.status_code,
                "message": exc.detail,
                "request_id": getattr(request.state, "request_id", None),
            }
        },
    )

@app.exception_handler(RequestValidationError)
async def validation_exception_handler(request: Request, exc: RequestValidationError):
    """Friendly validation errors — maps Pydantic errors to API response."""
    errors = [
        {"field": ".".join(str(l) for l in e["loc"][1:]), "message": e["msg"]}
        for e in exc.errors()
    ]
    return JSONResponse(
        status_code=422,
        content={"error": {"code": 422, "message": "Validation failed", "fields": errors}},
    )


# ─────────────────────────────────────────────────────────────────────────────
# SMOKE TESTS
# ─────────────────────────────────────────────────────────────────────────────

async def run_tests():
    section("Smoke Tests")

    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as c:

        # S2: middleware headers
        r = await c.get("/s2/middleware-demo")
        assert r.status_code == 200
        assert "x-request-id" in r.headers
        assert "x-process-time-ms" in r.headers
        print(f"  ✓ S2 middleware — request_id={r.headers['x-request-id'][:8]}...")

        # S3: login
        r = await c.post("/s3/token", data={"username": "alice", "password": "secret"})
        assert r.status_code == 200
        tokens = r.json()
        assert "access_token" in tokens and "refresh_token" in tokens
        print("  ✓ S3 login — access + refresh tokens issued")

        alice_token = tokens["access_token"]
        alice_refresh = tokens["refresh_token"]

        # S3: access protected route
        r = await c.get("/s3/me", headers={"Authorization": f"Bearer {alice_token}"})
        assert r.status_code == 200
        assert r.json()["username"] == "alice"
        print("  ✓ S3 JWT auth — /me returns user data")

        # S3: bad token
        r = await c.get("/s3/me", headers={"Authorization": "Bearer bad.token.here"})
        assert r.status_code == 401
        print("  ✓ S3 JWT auth — invalid token rejected")

        # S3: refresh token rotation
        r = await c.post(f"/s3/refresh?refresh_token={alice_refresh}")
        assert r.status_code == 200
        new_tokens = r.json()
        assert new_tokens["access_token"] != alice_token  # new token issued
        print("  ✓ S3 refresh token rotation — new tokens issued")

        # S3: old refresh token now invalid (rotated)
        r = await c.post(f"/s3/refresh?refresh_token={alice_refresh}")
        assert r.status_code == 401
        print("  ✓ S3 refresh token — old token rejected after rotation")

        # S4: RBAC admin route — alice has admin role
        alice_token2 = new_tokens["access_token"]
        r = await c.get("/s4/admin-only", headers={"Authorization": f"Bearer {alice_token2}"})
        assert r.status_code == 200
        print("  ✓ S4 RBAC — admin access granted to alice")

        # S4: bob (user role only) cannot access admin route
        r = await c.post("/s3/token", data={"username": "bob", "password": "password"})
        bob_token = r.json()["access_token"]
        r = await c.get("/s4/admin-only", headers={"Authorization": f"Bearer {bob_token}"})
        assert r.status_code == 403
        print("  ✓ S4 RBAC — admin access denied to bob (user role)")

        # S5: API key auth
        r = await c.get("/s5/api-key-protected", headers={"X-API-Key": "prod-key-abc123"})
        assert r.status_code == 200
        print("  ✓ S5 API key auth — valid key accepted")

        r = await c.get("/s5/api-key-protected", headers={"X-API-Key": "wrong-key"})
        assert r.status_code == 403
        print("  ✓ S5 API key auth — invalid key rejected")

        # S6: rate limiter header present
        r = await c.get("/s6/rate-limited")
        assert "x-ratelimit-remaining" in r.headers
        print(f"  ✓ S6 rate limiter — remaining={r.headers['x-ratelimit-remaining']}")

        # S7: standardized error shape
        r = await c.get("/s3/me")  # no auth header
        body = r.json()
        assert "error" in body and "code" in body["error"]
        print(f"  ✓ S7 exception handler — standardized error shape: {body['error']['code']}")


def main():
    print("═" * 60)
    print("  MOD-05: Middleware, Security & Auth")
    print("═" * 60)
    asyncio.run(run_tests())
    print("\n" + "═" * 60)
    print("  MOD-05 Complete! Key takeaways:")
    print("  • Middleware order: LIFO on request — outermost = last added")
    print("  • BaseHTTPMiddleware is simpler; pure ASGI is faster (no streaming bug)")
    print("  • JWT: access token short-lived, refresh token rotated on each use")
    print("  • secrets.compare_digest() — prevents timing attacks on key checks")
    print("  • RBAC via require_roles() factory — clean, composable")
    print("  • Sliding window rate limiter — use Redis in multi-worker prod")
    print("  • @app.exception_handler — standardize ALL error shapes")
    print("═" * 60)


if __name__ == "__main__":
    main()
