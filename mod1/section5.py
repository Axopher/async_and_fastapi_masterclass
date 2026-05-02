
import asyncio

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


asyncio.run(demonstrate_gather_wait_taskgroup())