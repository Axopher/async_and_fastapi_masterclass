import asyncio
import time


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

asyncio.run(demonstrate_task_vs_coroutine())


# In conclusion: 🧠 Mental model (this is what you should remember)
# Coroutine = function that CAN run
# Task      = coroutine that IS running
# Future    = placeholder for result
# ⚠️ Common mistake this lesson prevents

# People write:

# await a()
# await b()
# await c()

# Thinking:

# “these run together”

# ❌ They don’t

# ✅ Correct concurrent version
# tasks = [
#     asyncio.create_task(a()),
#     asyncio.create_task(b()),
#     asyncio.create_task(c()),
# ]

# await asyncio.gather(*tasks)
# 🧠 Final compression

# await = “wait here”
# create_task = “start it and move on”
# Concurrency only happens when multiple tasks are scheduled