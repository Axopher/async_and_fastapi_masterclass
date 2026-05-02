import asyncio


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