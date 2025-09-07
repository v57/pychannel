import asyncio
import time
from typing import Callable, Awaitable, List, Tuple

# Local import with fallback so the script can be run from the source directory or an installed package.
try:
    from pychannel import Channel
except ModuleNotFoundError:
    import os
    import sys
    sys.path.append(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
    from pychannel import Channel  # type: ignore


class TestingInfo:
    __slots__ = ("is_cancelled",)

    def __init__(self):
        self.is_cancelled: bool = False


async def run(client, info: TestingInfo, counter: List[int], ops: int = 100_000):
    for _ in range(ops):
        if info.is_cancelled:
            return
        try:
            await client.send("hello")
        except Exception:
            # Ignore individual send failures to keep stress running
            pass
        counter[0] += 1


async def start_test(
    name: str,
    test_fn: Callable[[object, TestingInfo, List[int]], Awaitable[None]],
    cancel_after: float = 0.5,
):
    info = TestingInfo()
    count_ref = [0]

    client = Channel().connect(2049)  # Non-blocking connect

    loop = asyncio.get_running_loop()
    loop.call_later(cancel_after, lambda: setattr(info, "is_cancelled", True))

    start_ns = time.perf_counter_ns()
    await test_fn(client, info, count_ref)
    elapsed = (time.perf_counter_ns() - start_ns) / 1_000_000_000

    # Avoid division by zero
    ops_per_sec = int(count_ref[0] / elapsed) if elapsed > 0 else 0
    formatted = f"{ops_per_sec:,}"

    print(f"{formatted:>12} ops  {name}")

    client.stop()


async def threads_test(thread_count: int, ops_per_thread: int = 100_000):
    async def _test(client, info: TestingInfo, counter: List[int]):
        tasks = []
        # If ops_per_thread is None, use default inside run (100_000)
        for _ in range(thread_count):
            tasks.append(
                asyncio.create_task(
                    run(client, info, counter, ops=ops_per_thread if ops_per_thread is not None else 100_000)
                )
            )
        await asyncio.gather(*tasks)
    return _test


async def main():
    await start_test("1 thread", await threads_test(1))
    await start_test("10 threads", await threads_test(10))
    await start_test("100 threads", await threads_test(100))
    await start_test("1000 threads", await threads_test(1000))
    await start_test("10000 threads", await threads_test(10_000))


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        pass

# channel.py
#    343 ops  1 thread
#  3,434 ops  10 threads
# 26,087 ops  100 threads
# 76,663 ops  1000 threads
# 63,390 ops  10000 threads

# channel.ts
# 52,514 ops 1 thread
# 202,026 ops 10 threads
# 323,713 ops 100 threads
# 317,170 ops 1000 threads
# 862,517 ops 10000 threads
