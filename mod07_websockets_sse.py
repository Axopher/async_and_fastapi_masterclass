"""
══════════════════════════════════════════════════════════════════════════════
MOD-07 · WebSockets, SSE & Streaming
FastAPI Mastery Curriculum — Advanced Phase

Topics (8/8 from curriculum):
  1. WebSocket protocol internals — framing, opcodes
  2. FastAPI WebSocket endpoint lifecycle
  3. ConnectionManager pattern for broadcast
  4. Server-Sent Events (SSE) with StreamingResponse
  5. Streaming LLM responses (token-by-token)
  6. Background tasks vs async tasks — which to use
  7. WebSocket authentication strategies
  8. Pub/Sub with Redis for multi-worker WebSocket

Run: .venv/bin/python3 mod07_websockets_sse.py
══════════════════════════════════════════════════════════════════════════════
"""

from __future__ import annotations

import asyncio
import json
import random
import time
from typing import AsyncGenerator

from fastapi import (
    BackgroundTasks,
    Depends,
    FastAPI,
    Query,
    Request,
    WebSocket,
    WebSocketDisconnect,
    WebSocketException,
    status,
)
from fastapi.responses import HTMLResponse, StreamingResponse
from fastapi.testclient import TestClient


def section(title: str):
    print(f"\n{'─'*60}\n  {title}\n{'─'*60}")


app = FastAPI(title="MOD-07: WebSockets, SSE & Streaming")


# ═════════════════════════════════════════════════════════════════════════════
# 1. WebSocket Protocol Internals
# ═════════════════════════════════════════════════════════════════════════════
"""
THEORY: How WebSockets Actually Work

  WebSocket is NOT HTTP. It STARTS as HTTP, then UPGRADES:

  Step 1 — HTTP Upgrade Request (client → server):
    GET /ws/chat HTTP/1.1
    Host: example.com
    Upgrade: websocket           ← "I want to upgrade to WebSocket"
    Connection: Upgrade
    Sec-WebSocket-Key: dGhlIHNh...  ← random base64 key for handshake
    Sec-WebSocket-Version: 13

  Step 2 — HTTP 101 Response (server → client):
    HTTP/1.1 101 Switching Protocols
    Upgrade: websocket
    Connection: Upgrade
    Sec-WebSocket-Accept: s3pPL...  ← SHA1(key + magic GUID), proves server understands WS

  Step 3 — The TCP connection stays open. Now both sides communicate using
           WebSocket FRAMES (binary protocol, not HTTP anymore):

  ┌────────────────────────────────────────────────────┐
  │ WebSocket Frame Format:                            │
  │                                                    │
  │  Bit 0: FIN (1 = this is the last fragment)       │
  │  Bits 1-3: RSV (reserved, must be 0)              │
  │  Bits 4-7: OPCODE                                  │
  │    0x1 = Text frame                                │
  │    0x2 = Binary frame                              │
  │    0x8 = Close                                     │
  │    0x9 = Ping                                      │
  │    0xA = Pong                                      │
  │  Bit 8: MASK (1 = payload is XOR masked)          │
  │  Bits 9-15+: Payload Length                        │
  │  (4 bytes): Masking Key (if MASK=1)               │
  │  (N bytes): Payload Data                           │
  └────────────────────────────────────────────────────┘

  Key points:
  - Bi-directional: both client and server can send at any time
  - Low overhead: no HTTP headers per message (just 2-14 byte frame header)
  - Ping/Pong frames are used for keepalive (detect dead connections)
  - Close frame initiates a clean shutdown (close code + reason)
"""


# ═════════════════════════════════════════════════════════════════════════════
# 2-3. FastAPI WebSocket Endpoint + ConnectionManager
# ═════════════════════════════════════════════════════════════════════════════
"""
THEORY: The WebSocket Lifecycle in FastAPI

  1. Client sends HTTP Upgrade request
  2. FastAPI creates a WebSocket object
  3. Your code calls `await websocket.accept()` → sends HTTP 101
  4. You enter an infinite `while True` loop calling `await websocket.receive_text()`
  5. When client disconnects, `receive_text()` raises WebSocketDisconnect
  6. You MUST catch WebSocketDisconnect to do cleanup

  ConnectionManager: A registry of all active connections. Needed because
  WebSockets are stateful — you need to know WHO is connected to broadcast.
"""

class ConnectionManager:
    """
    Tracks active WebSocket connections per user_id.
    This is the standard pattern used in production chat systems.
    """
    def __init__(self):
        self.active_connections: dict[str, WebSocket] = {}

    async def connect(self, user_id: str, websocket: WebSocket):
        await websocket.accept()
        self.active_connections[user_id] = websocket
        print(f"  [Manager] {user_id} connected. Active: {len(self.active_connections)}")

    def disconnect(self, user_id: str):
        if user_id in self.active_connections:
            del self.active_connections[user_id]
            print(f"  [Manager] {user_id} disconnected. Active: {len(self.active_connections)}")

    async def send_personal(self, message: str, user_id: str):
        ws = self.active_connections.get(user_id)
        if ws:
            await ws.send_text(message)

    async def broadcast(self, message: str, exclude: str | None = None):
        """Send a message to all connected users except `exclude`."""
        for uid, ws in self.active_connections.items():
            if uid != exclude:
                await ws.send_text(message)


manager = ConnectionManager()


# ═════════════════════════════════════════════════════════════════════════════
# 7. WebSocket Authentication Strategies
# ═════════════════════════════════════════════════════════════════════════════
"""
THEORY: Auth in WebSockets — The Browser Limitation

  The JavaScript WebSocket API does NOT support custom headers:
    new WebSocket("ws://...", { headers: {"Authorization": "Bearer ..."} })
    // ↑ THIS DOESN'T EXIST. No headers parameter.

  Strategies (from easiest to most secure):

  1. QUERY PARAM TOKEN: ws://host/ws?token=abc123
     - Simple, works everywhere
     - RISK: Token appears in server access logs and browser history

  2. FIRST MESSAGE AUTH: Connect first, send token as the first message
     - More secure (token not in URL)
     - Requires custom protocol (server must handle auth state)

  3. TICKET-BASED (BEST):
     a. Client calls POST /auth/ws-ticket → gets a one-time-use, short-lived ticket
     b. Client connects: ws://host/ws?ticket=<ticket>
     c. Server validates ticket, then deletes it (single-use)
     - Most secure: ticket is short-lived, one-time-use, not a real token
"""

async def verify_ws_token(token: str | None = Query(None)):
    """Strategy 1: Query param token. Simple but visible in logs."""
    if token != "secret-token":
        raise WebSocketException(code=status.WS_1008_POLICY_VIOLATION, reason="Invalid Token")
    return token


@app.websocket("/ws/chat/{user_id}")
async def websocket_chat(
    websocket: WebSocket,
    user_id: str,
    token: str = Depends(verify_ws_token),
):
    """Complete WebSocket chat endpoint with auth, broadcast, and cleanup."""
    await manager.connect(user_id, websocket)
    await manager.broadcast(f"User {user_id} joined the chat", exclude=user_id)

    try:
        while True:
            data = await websocket.receive_text()
            
            try:
                payload = json.loads(data)
                text = payload.get("text", "")
            except json.JSONDecodeError:
                text = data

            await manager.send_personal(f"You wrote: {text}", user_id)
            await manager.broadcast(f"{user_id} says: {text}", exclude=user_id)

    except WebSocketDisconnect as e:
        manager.disconnect(user_id)
        await manager.broadcast(f"User {user_id} left the chat")
        print(f"  [WS] Disconnect code: {e.code}")


# ═════════════════════════════════════════════════════════════════════════════
# 4. Server-Sent Events (SSE) with StreamingResponse
# ═════════════════════════════════════════════════════════════════════════════
"""
THEORY: SSE vs WebSocket — When to Use Each

  ┌──────────────────────┬──────────────────────┬──────────────────────┐
  │ Feature              │ WebSocket            │ SSE                  │
  ├──────────────────────┼──────────────────────┼──────────────────────┤
  │ Direction            │ Bidirectional        │ Server → Client only │
  │ Protocol             │ ws:// (custom)       │ HTTP (standard)      │
  │ Auto-reconnect       │ No (must implement)  │ Yes (built into API) │
  │ Works through proxy  │ Sometimes breaks     │ Always works         │
  │ Browser API          │ WebSocket            │ EventSource          │
  │ Best for             │ Chat, gaming         │ Notifications, feeds │
  │ Connection overhead  │ Upgrade handshake    │ Standard HTTP        │
  └──────────────────────┴──────────────────────┴──────────────────────┘

  SSE format (the text/event-stream protocol):
    data: Hello World\n\n           ← Simple message
    event: update\n                  ← Named event
    data: {"price": 42.5}\n\n
    id: 123\n                        ← Event ID (for reconnection)
    retry: 3000\n                    ← Reconnect interval in ms
"""

async def event_generator() -> AsyncGenerator[str, None]:
    """
    Generates SSE events. Each event is a string formatted as:
    "data: <payload>\n\n"
    
    The double newline is REQUIRED — it signals end of the event.
    """
    for i in range(5):
        await asyncio.sleep(0.3)
        data = json.dumps({"event_id": i, "timestamp": time.time(), "message": f"Event #{i}"})
        yield f"data: {data}\n\n"
    
    # Send a final "done" event
    yield f"event: done\ndata: stream complete\n\n"


@app.get("/sse/events")
async def sse_endpoint():
    """
    Server-Sent Events endpoint.
    The client uses EventSource("http://host/sse/events") in JavaScript.
    """
    return StreamingResponse(
        event_generator(),
        media_type="text/event-stream",
        headers={
            "Cache-Control": "no-cache",      # Don't cache SSE responses
            "Connection": "keep-alive",        # Keep the connection open
            "X-Accel-Buffering": "no",         # Disable Nginx buffering
        },
    )


# ═════════════════════════════════════════════════════════════════════════════
# 5. Streaming LLM Responses (Token-by-Token)
# ═════════════════════════════════════════════════════════════════════════════
"""
THEORY: How ChatGPT-style Streaming Works

  When you call an LLM API with stream=True, you get tokens one at a time.
  You want to forward these to the browser immediately, not wait for the
  entire response to be generated (which could take 10+ seconds).

  Architecture:
    Client ← SSE ← FastAPI ← HTTP chunks ← OpenAI API

  The key is using StreamingResponse with an async generator that yields
  each token as it arrives from the LLM.
"""

async def fake_llm_stream(prompt: str) -> AsyncGenerator[str, None]:
    """Simulates an LLM generating tokens one at a time."""
    response_words = f"I received your prompt: '{prompt}'. Here is my thoughtful response about the topic.".split()
    for word in response_words:
        await asyncio.sleep(0.1)  # Simulate LLM thinking time per token
        yield f"data: {json.dumps({'token': word + ' '})}\n\n"
    yield "data: [DONE]\n\n"


@app.get("/llm/stream")
async def stream_llm(prompt: str = "Tell me about FastAPI"):
    """
    Streams LLM tokens to the client in real-time.
    
    Client code:
      const es = new EventSource("/llm/stream?prompt=Hello");
      es.onmessage = (e) => {
          if (e.data === "[DONE]") { es.close(); return; }
          const { token } = JSON.parse(e.data);
          document.getElementById("output").textContent += token;
      };
    """
    return StreamingResponse(
        fake_llm_stream(prompt),
        media_type="text/event-stream",
    )


# ═════════════════════════════════════════════════════════════════════════════
# 6. BackgroundTasks vs asyncio.create_task()
# ═════════════════════════════════════════════════════════════════════════════
"""
THEORY: Two Ways to Run Fire-and-Forget Logic

  ┌─────────────────────────┬────────────────────────────────────────────┐
  │ BackgroundTasks          │ asyncio.create_task()                     │
  ├─────────────────────────┼────────────────────────────────────────────┤
  │ Runs AFTER response     │ Runs DURING request (concurrent)          │
  │ Managed by Starlette    │ Managed by the event loop                 │
  │ Cannot affect response  │ CAN affect response (if awaited)          │
  │ Safe: always runs       │ Risky: may be cancelled if request ends   │
  │ Use for: audit logs,    │ Use for: fan-out queries, parallel fetches│
  │   notifications, cleanup│   to build the response faster            │
  └─────────────────────────┴────────────────────────────────────────────┘

  CRITICAL INSIGHT:
    BackgroundTasks are for work you do AFTER sending the response.
    create_task is for work you do DURING the request to speed it up.
    They are NOT interchangeable.
"""

async def write_audit_log(action: str):
    """Simulated audit log — runs AFTER the response is sent."""
    print(f"  [Audit] Writing '{action}' (runs after HTTP response was sent)")
    await asyncio.sleep(0.2)
    print(f"  [Audit] '{action}' written successfully")


async def fetch_user_data(user_id: int) -> dict:
    """Simulated slow service call — runs DURING the request."""
    await asyncio.sleep(0.1)
    return {"user_id": user_id, "name": f"User_{user_id}"}


async def fetch_user_orders(user_id: int) -> list:
    """Simulated slow service call — runs DURING the request."""
    await asyncio.sleep(0.1)
    return [{"order_id": i, "total": i * 10.0} for i in range(3)]


@app.get("/s6/dashboard/{user_id}")
async def user_dashboard(user_id: int, background_tasks: BackgroundTasks):
    """
    Demonstrates BOTH patterns in one endpoint:
    - create_task() to fetch user data and orders CONCURRENTLY (during request)
    - BackgroundTasks to write an audit log AFTER the response
    """
    # Fan-out: fetch user data and orders in parallel (saves 0.1s vs sequential)
    user_task   = asyncio.create_task(fetch_user_data(user_id))
    orders_task = asyncio.create_task(fetch_user_orders(user_id))
    user_data, user_orders = await user_task, await orders_task

    # This runs AFTER the response is sent to the client
    background_tasks.add_task(write_audit_log, f"dashboard_viewed:{user_id}")

    return {"user": user_data, "orders": user_orders}


# ═════════════════════════════════════════════════════════════════════════════
# 8. Pub/Sub with Redis for Multi-Worker WebSocket
# ═════════════════════════════════════════════════════════════════════════════
"""
THEORY: Why In-Memory ConnectionManager Breaks at Scale

  If you deploy with: gunicorn -w 4 -k uvicorn.workers.UvicornWorker main:app
  
  You have 4 SEPARATE Python processes, each with its OWN ConnectionManager dict.
  User Alice connects to Worker 1. User Bob connects to Worker 3.
  When Alice sends a message, Worker 1's ConnectionManager doesn't know about Bob.
  Bob never receives the message. BROKEN.

  Solution: Redis Pub/Sub

  ┌────────────────────────────────────────────────────────────┐
  │                        Redis Server                       │
  │                   Channel: "chat_room"                    │
  └────────────┬──────────┬──────────┬──────────┬─────────────┘
               │          │          │          │
         ┌─────┴─────┐ ┌─┴──────┐ ┌─┴──────┐ ┌─┴──────┐
         │ Worker 1  │ │Worker 2│ │Worker 3│ │Worker 4│
         │ Alice ◄─  │ │        │ │ Bob ◄─ │ │        │
         └───────────┘ └────────┘ └────────┘ └────────┘

  When Alice sends "Hello":
    1. Worker 1 publishes "Hello" to Redis channel "chat_room"
    2. Redis pushes "Hello" to ALL subscribed workers (1, 2, 3, 4)
    3. Each worker's listener calls manager.broadcast("Hello") locally
    4. Worker 3 pushes "Hello" to Bob's WebSocket
    
  Implementation:
    
    import redis.asyncio as redis
    
    # On app startup:
    redis_client = redis.from_url("redis://localhost")
    pubsub = redis_client.pubsub()
    await pubsub.subscribe("chat_room")
    
    # Background listener (started with asyncio.create_task in lifespan):
    async def redis_listener():
        async for message in pubsub.listen():
            if message["type"] == "message":
                data = message["data"].decode()
                await manager.broadcast(data)
    
    # When a user sends a message (in websocket_chat):
    await redis_client.publish("chat_room", f"{user_id}: {text}")
    # DON'T call manager.broadcast() — Redis will trigger it on all workers
"""


# ═════════════════════════════════════════════════════════════════════════════
# SMOKE TESTS
# ═════════════════════════════════════════════════════════════════════════════

async def run_tests():
    import httpx
    
    section("Smoke Tests")

    # ── WebSocket Tests ────────────────────────────────────────────────────
    client = TestClient(app)
    
    print("\n  WebSocket Chat Tests:")
    with client.websocket_connect("/ws/chat/alice?token=secret-token") as ws_alice:
        print("  ✓ Alice connected")
        
        with client.websocket_connect("/ws/chat/bob?token=secret-token") as ws_bob:
            print("  ✓ Bob connected")
            
            join_msg = ws_alice.receive_text()
            assert join_msg == "User bob joined the chat"
            print(f"  ✓ Alice received: '{join_msg}'")
            
            ws_bob.send_text("Hello!")
            bob_echo = ws_bob.receive_text()
            assert bob_echo == "You wrote: Hello!"
            
            alice_msg = ws_alice.receive_text()
            assert alice_msg == "bob says: Hello!"
            print(f"  ✓ Alice received broadcast: '{alice_msg}'")
            
        disconnect_msg = ws_alice.receive_text()
        assert disconnect_msg == "User bob left the chat"
        print(f"  ✓ Disconnect handled: '{disconnect_msg}'")

    # Auth rejection
    try:
        with client.websocket_connect("/ws/chat/hacker?token=wrong"):
            pass
    except WebSocketDisconnect as e:
        print(f"  ✓ Invalid token rejected (code {e.code})")

    # ── SSE Tests ──────────────────────────────────────────────────────────
    print("\n  SSE Tests:")
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as http:
        r = await http.get("/sse/events")
        assert r.status_code == 200
        assert "text/event-stream" in r.headers["content-type"]
        lines = [l for l in r.text.strip().split("\n") if l.startswith("data:")]
        print(f"  ✓ SSE endpoint returned {len(lines)} data events")
        
        # LLM streaming test
        r = await http.get("/llm/stream?prompt=test")
        assert r.status_code == 200
        assert "[DONE]" in r.text
        print("  ✓ LLM streaming endpoint works (token-by-token)")

    # ── BackgroundTask + create_task test ──────────────────────────────────
    print("\n  Background + Async Task Tests:")
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as http:
        start = time.perf_counter()
        r = await http.get("/s6/dashboard/42")
        elapsed = time.perf_counter() - start
        assert r.status_code == 200
        data = r.json()
        assert data["user"]["user_id"] == 42
        assert len(data["orders"]) == 3
        print(f"  ✓ Dashboard: concurrent fetches completed in {elapsed:.3f}s")
        # Background task runs after response — wait briefly
        await asyncio.sleep(0.5)


def main():
    print("═" * 60)
    print("  MOD-07: WebSockets, SSE & Streaming")
    print("═" * 60)
    asyncio.run(run_tests())
    print("\n" + "═" * 60)
    print("  MOD-07 Complete! Key takeaways:")
    print("  • WebSocket: HTTP → 101 Upgrade → binary frames (bidirectional)")
    print("  • Always catch WebSocketDisconnect for cleanup")
    print("  • SSE: Server→Client only, uses text/event-stream, auto-reconnects")
    print("  • LLM streaming: async generator + StreamingResponse → token-by-token")
    print("  • BackgroundTasks = after response | create_task = during request")
    print("  • WS auth: query params or ticket-based (browsers can't send headers)")
    print("  • Multi-worker WS requires Redis Pub/Sub (in-memory dict breaks)")
    print("═" * 60)


if __name__ == "__main__":
    main()
