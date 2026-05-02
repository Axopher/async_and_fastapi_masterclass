import asyncio
import time
import functools
from concurrent.futures import ThreadPoolExecutor, ProcessPoolExecutor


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
