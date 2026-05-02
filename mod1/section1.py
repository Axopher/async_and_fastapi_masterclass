import time
import threading
from concurrent.futures import ProcessPoolExecutor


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
    
    print("here->", results)
    elapsed = time.perf_counter() - start
    print(f"4 CPU tasks with processes: {elapsed:.2f}s | results sum: {sum(results)}")

demo_processes_for_cpu()

