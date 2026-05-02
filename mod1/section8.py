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
