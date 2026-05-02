import asyncio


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


# demonstrate_generator_protocol()
asyncio.run(demonstrate_coroutine_protocol())