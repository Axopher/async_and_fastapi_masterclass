import asyncio

# ─────────────────────────────────────────────────────────────────────────────
# SECTION 3: Event Loop Internals
# ─────────────────────────────────────────────────────────────────────────────
"""
THEORY: The event loop is a scheduler that:
  1. Maintains a queue of ready callbacks
  2. Uses I/O polling (epoll on Linux, kqueue on macOS, IOCP on Windows)
  3. On each iteration ("tick"):
     a. Run all ready callbacks
     b. Poll I/O with a timeout
     c. Schedule callbacks for completed I/O
     d. Run scheduled (time-based) callbacks

  Key insight: asyncio is SINGLE-THREADED. Only one coroutine runs at a time.
  "Concurrency" means rapidly switching between suspended coroutines.
"""


async def demonstrate_event_loop():
    print("\n─── Event Loop Internals ───")

    loop = asyncio.get_running_loop()
    print(f"  Loop type: {type(loop).__name__}")
    print(f"  Loop running: {loop.is_running()}")

    # Schedule a plain callback (not a coroutine)
    loop.call_soon(lambda: print("  [callback] called_soon fired"))

    # Yield once to let call_soon execute
    await asyncio.sleep(0)

    # Time-based scheduling
    start = loop.time()
    loop.call_later(0.01, lambda: print(f"  [callback] call_later fired after {loop.time()-start:.3f}s"))
    await asyncio.sleep(0.02)


asyncio.run(demonstrate_event_loop())
