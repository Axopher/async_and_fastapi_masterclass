"""
══════════════════════════════════════════════════════════════════════════════
MOD-01 · Python Concurrency Model & Async Internals
FastAPI Mastery Curriculum — Foundation Phase
══════════════════════════════════════════════════════════════════════════════

Run sections one at a time. Each section has theory, then runnable code.
Prerequisites: Python 3.11+, uvloop (optional: pip install uvloop)
"""

import asyncio
import time
import threading
import multiprocessing
import functools
from concurrent.futures import ThreadPoolExecutor, ProcessPoolExecutor


# ─────────────────────────────────────────────────────────────────────────────
# SECTION 1: GIL, Threads, Processes — when each wins
# ─────────────────────────────────────────────────────────────────────────────
"""
THEORY:
  GIL (Global Interpreter Lock) = Only one thread executes Python bytecode
  at a time. This means:

    • Threads  → good for I/O-bound work (GIL released during I/O)
    • Processes → good for CPU-bound work (each process has own GIL)
    • Asyncio   → best for high-concurrency I/O (no threads, no GIL overhead)

  The GIL is NOT a problem for async code because async uses cooperative
  multitasking — tasks yield voluntarily at `await` points.
"""


def io_bound_task(name: str, seconds: float) -> str:
    """Simulates I/O (network, disk). GIL released during time.sleep."""
    time.sleep(seconds)
    return f"{name} done"


def cpu_bound_task(n: int) -> int:
    """Pure CPU work. GIL held the entire time."""
    return sum(i * i for i in range(n))


def demo_threads_for_io():
    """Threads win for I/O because GIL is released during blocking calls."""
    print("\n─── Threads for I/O ───")
    start = time.perf_counter()
    threads = [
        threading.Thread(target=io_bound_task, args=(f"task-{i}", 1))
        for i in range(5)
    ]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    elapsed = time.perf_counter() - start
    print(f"5 × 1s I/O tasks with threads: {elapsed:.2f}s (expected ~1s)")


def demo_processes_for_cpu():
    """Processes win for CPU because each gets its own GIL."""
    print("\n─── Processes for CPU ───")
    start = time.perf_counter()
    with ProcessPoolExecutor(max_workers=4) as pool:
        results = list(pool.map(cpu_bound_task, [10_000_000] * 4))
    elapsed = time.perf_counter() - start
    print(f"4 CPU tasks with processes: {elapsed:.2f}s | results sum: {sum(results)}")


# ─────────────────────────────────────────────────────────────────────────────
# SECTION 2: Generator Protocol → Coroutines → async/await desugaring
# ─────────────────────────────────────────────────────────────────────────────
"""
THEORY: async/await is syntax sugar over generators + a special protocol.

  # This generator:
  def gen():
      yield 1
      yield 2

  # Became the coroutine protocol:
  async def coro():
      await asyncio.sleep(1)   # __await__ under the hood

  Under the hood, `await expr` calls `expr.__await__()` which returns an
  iterator. The event loop drives it by calling .send(None) / .throw(exc).
"""


def demonstrate_generator_protocol():
    """Show how generators work — the foundation of async."""
    print("\n─── Generator Protocol ───")

    def simple_gen():
        print("  [gen] before first yield")
        val = yield "first"
        print(f"  [gen] got {val!r} after first yield")
        yield "second"

    g = simple_gen()
    result = g.send(None)   # start the generator (must be None first)
    print(f"  [caller] received: {result!r}")
    result = g.send("hello")
    print(f"  [caller] received: {result!r}")


async def demonstrate_coroutine_protocol():
    """Coroutine = generator that yields Futures to the event loop."""
    print("\n─── Coroutine Protocol ───")

    async def inner():
        print("  [inner] about to suspend")
        await asyncio.sleep(0)   # yields control to event loop
        print("  [inner] resumed")
        return 42

    result = await inner()
    print(f"  [outer] got result: {result}")

    # asyncio.sleep(0) is equivalent to:
    # "yield control to event loop right now, resume me ASAP"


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


# ─────────────────────────────────────────────────────────────────────────────
# SECTION 4: Tasks vs Coroutines vs Futures
# ─────────────────────────────────────────────────────────────────────────────
"""
THEORY:
  Coroutine  = a paused computation. Not yet scheduled. Calling async def
               returns a coroutine object. It does nothing until awaited.

  Future     = a placeholder for a result that will exist later.
               Low-level. Usually you don't create these manually.

  Task       = a Future that wraps a Coroutine and schedules it on the
               event loop immediately. Created with asyncio.create_task().

  KEY INSIGHT:
    await coro()          → runs coro sequentially (waits for it to finish)
    asyncio.create_task() → schedules coro concurrently (runs alongside you)
"""


async def demonstrate_task_vs_coroutine():
    print("\n─── Task vs Coroutine vs Future ───")

    async def worker(name: str, delay: float) -> str:
        await asyncio.sleep(delay)
        return f"{name} finished"

    # Sequential (no concurrency): total ~2s
    start = time.perf_counter()
    r1 = await worker("A", 1)
    r2 = await worker("B", 1)
    print(f"  Sequential: {time.perf_counter()-start:.2f}s | {r1}, {r2}")

    # Concurrent with create_task: total ~1s
    start = time.perf_counter()
    task_a = asyncio.create_task(worker("C", 1))
    task_b = asyncio.create_task(worker("D", 1))
    r1 = await task_a
    r2 = await task_b
    print(f"  Concurrent tasks: {time.perf_counter()-start:.2f}s | {r1}, {r2}")

    # Inspect a task
    task = asyncio.create_task(worker("E", 0.1))
    print(f"  Task done? {task.done()}")
    await task
    print(f"  Task done now? {task.done()} | result: {task.result()}")


# ─────────────────────────────────────────────────────────────────────────────
# SECTION 5: asyncio.gather, asyncio.wait, TaskGroup (3.11+)
# ─────────────────────────────────────────────────────────────────────────────


async def demonstrate_gather_wait_taskgroup():
    print("\n─── gather / wait / TaskGroup ───")

    async def job(n: int) -> int:
        await asyncio.sleep(n * 0.1)
        if n == 3:
            raise ValueError(f"job {n} failed!")
        return n * n

    # gather: collect all results (or exceptions with return_exceptions=True)
    results = await asyncio.gather(
        job(1), job(2), job(3), job(4),
        return_exceptions=True   # don't cancel others on failure
    )
    print(f"  gather results: {results}")

    # asyncio.wait: more control — returns (done, pending) sets
    tasks = [asyncio.create_task(job(i)) for i in range(1, 4)]
    done, pending = await asyncio.wait(tasks, timeout=0.25)
    print(f"  wait: {len(done)} done, {len(pending)} pending (timeout=0.25s)")
    for t in pending:
        t.cancel()

    # TaskGroup (Python 3.11+): structured concurrency
    # If ANY task raises, ALL others are cancelled automatically
    print("  TaskGroup:")
    try:
        async with asyncio.TaskGroup() as tg:
            t1 = tg.create_task(job(1))
            t2 = tg.create_task(job(2))
            # t3 = tg.create_task(job(3))  # uncomment to see cancellation
        print(f"  TaskGroup results: {t1.result()}, {t2.result()}")
    except* ValueError as eg:
        print(f"  TaskGroup caught: {eg.exceptions}")


# ─────────────────────────────────────────────────────────────────────────────
# SECTION 6: Cancellation, Timeouts, Shields
# ─────────────────────────────────────────────────────────────────────────────


async def demonstrate_cancellation():
    print("\n─── Cancellation / Timeouts / Shield ───")

    async def long_task(name: str) -> str:
        try:
            await asyncio.sleep(10)
            return f"{name} done"
        except asyncio.CancelledError:
            print(f"  [{name}] caught CancelledError — cleaning up")
            raise   # ALWAYS re-raise CancelledError

    # Timeout with asyncio.timeout (Python 3.11+)
    try:
        async with asyncio.timeout(0.1):
            result = await long_task("timeout-demo")
    except asyncio.TimeoutError:
        print("  asyncio.timeout: caught TimeoutError")

    # asyncio.wait_for (older style, still valid)
    try:
        result = await asyncio.wait_for(long_task("wait_for-demo"), timeout=0.1)
    except asyncio.TimeoutError:
        print("  wait_for: caught TimeoutError")

    # Shield: protect inner work from outer cancellation
    async def critical_cleanup():
        await asyncio.sleep(0.01)
        print("  [critical_cleanup] completed (shielded!)")

    # Create the real task
    inner_task = asyncio.create_task(critical_cleanup())
    # Shield wraps it — cancelling the shield leaves inner_task running
    shielded_future = asyncio.shield(inner_task)
    shielded_future.cancel()   # cancel the shield, NOT the inner task
    try:
        await shielded_future
    except asyncio.CancelledError:
        print("  shield future cancelled — inner_task still runs:")
    await inner_task   # inner_task still completes!


# ─────────────────────────────────────────────────────────────────────────────
# SECTION 7: Running Sync Code in Thread/Process Pools
# ─────────────────────────────────────────────────────────────────────────────
"""
THEORY:
  You CANNOT call blocking sync code from async context without wrapping it.
  time.sleep() in an async function blocks the ENTIRE event loop.

  Solution: run_in_executor() offloads to a thread or process pool,
  returns an awaitable Future.
"""


def blocking_io(seconds: float) -> str:
    """Old sync library — can't be made async."""
    time.sleep(seconds)
    return f"blocking_io({seconds}) done"


def cpu_task(n: int) -> int:
    return sum(i * i for i in range(n))


async def demonstrate_run_in_executor():
    print("\n─── run_in_executor ───")

    loop = asyncio.get_running_loop()

    # Thread pool for I/O-bound sync code
    with ThreadPoolExecutor(max_workers=4) as pool:
        # Run 3 blocking calls concurrently
        results = await asyncio.gather(
            loop.run_in_executor(pool, blocking_io, 0.1),
            loop.run_in_executor(pool, blocking_io, 0.1),
            loop.run_in_executor(pool, blocking_io, 0.1),
        )
    print(f"  ThreadPool results: {results}")

    # Process pool for CPU-bound work
    with ProcessPoolExecutor(max_workers=2) as pool:
        result = await loop.run_in_executor(
            pool,
            functools.partial(cpu_task, 1_000_000)
        )
    print(f"  ProcessPool CPU result: {result}")


# ─────────────────────────────────────────────────────────────────────────────
# SECTION 8: uvloop — drop-in faster event loop
# ─────────────────────────────────────────────────────────────────────────────
"""
THEORY:
  uvloop is a Cython implementation of the asyncio event loop built on libuv
  (same C library used by Node.js). It's typically 2-4x faster than the
  default asyncio event loop.

  Installation: pip install uvloop

  Usage:
    import uvloop
    asyncio.run(main(), loop_factory=uvloop.new_event_loop)  # Python 3.11+

    # Or globally:
    uvloop.install()   # monkey-patches asyncio.new_event_loop
"""


def install_uvloop_if_available():
    try:
        import uvloop
        uvloop.install()
        print("  uvloop installed — faster event loop active!")
    except ImportError:
        print("  uvloop not installed. pip install uvloop for 2-4x speedup.")


# ─────────────────────────────────────────────────────────────────────────────
# MAIN: Run all demonstrations
# ─────────────────────────────────────────────────────────────────────────────


async def main():
    print("═" * 70)
    print("  MOD-01: Python Concurrency Model & Async Internals")
    print("═" * 70)

    install_uvloop_if_available()
    demonstrate_generator_protocol()
    await demonstrate_coroutine_protocol()
    await demonstrate_event_loop()
    await demonstrate_task_vs_coroutine()
    await demonstrate_gather_wait_taskgroup()
    await demonstrate_cancellation()
    await demonstrate_run_in_executor()

    print("\n═" * 70)
    print("  MOD-01 Complete! Key takeaways:")
    print("  • Threads → I/O | Processes → CPU | Asyncio → high-concurrency I/O")
    print("  • async/await is generator protocol + event loop scheduler")
    print("  • create_task() = concurrent | await coro() = sequential")
    print("  • ALWAYS re-raise CancelledError")
    print("  • NEVER call blocking code from async — use run_in_executor()")
    print("  • Use uvloop in production for free 2-4x speedup")


if __name__ == "__main__":
    # Comment this out and uncomment below to use uvloop:
    asyncio.run(main())

    # With uvloop (Python 3.11+):
    # import uvloop
    # asyncio.run(main(), loop_factory=uvloop.new_event_loop)
