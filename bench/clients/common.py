"""What the three bench clients share: arguments, timing, memory and the result line."""

from __future__ import annotations

import argparse
import asyncio
import json
import os
import socket
import statistics
import sys
import time
from collections.abc import Awaitable, Callable, Coroutine
from dataclasses import dataclass, field

import psutil

_proc = psutil.Process()

# A REST call slower than this counts towards the result's "over_5ms".
SLOW_CALL_S = 0.005

# Nothing in a benchmark run may reach the real Discord: refuse to resolve any other host.
_getaddrinfo = socket.getaddrinfo


def _local_only(host, *rest, **kw):  # noqa: ANN001, ANN002, ANN003, ANN202
    if host not in {"127.0.0.1", "localhost", None, b"127.0.0.1"}:
        msg = f"benchmark tried to reach {host!r}"
        raise OSError(msg)
    return _getaddrinfo(host, *rest, **kw)


socket.getaddrinfo = _local_only


def args() -> argparse.Namespace:
    p = argparse.ArgumentParser()
    p.add_argument("--port", type=int, default=8765)
    p.add_argument("--shards", type=int, default=1)
    p.add_argument("--pings", type=int, default=0, help="!ping commands expected before !done")
    p.add_argument("--listen", action="store_true", help="add an on_message listener that counts every message")
    p.add_argument("--rest", action="store_true", help="run the REST latency test after !mark")
    p.add_argument("--channel", type=int, default=0)
    p.add_argument("--stream", action="store_true", help="wait for !done after !mark")
    p.add_argument("--timeout", type=float, default=300)
    p.add_argument("--latency", action="store_true", help="time each gateway dispatch (Luna only)")
    return p.parse_args()


def mb(n: int) -> float:
    return round(n / 1_048_576, 1)


def peak() -> int:
    info = _proc.memory_info()
    if sys.platform == "win32":
        return int(getattr(info, "peak_wset", 0) or info.rss)
    # psutil has no peak RSS on POSIX, and the current RSS after a run understates it.
    import resource  # noqa: PLC0415 - POSIX only

    maxrss = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    return maxrss if sys.platform == "darwin" else maxrss * 1024  # bytes on macOS, KiB on Linux


@dataclass
class Run:
    t0: float
    a: argparse.Namespace
    lib: str
    t_import: float = 0
    marks: int = 0
    messages: int = 0
    pings: int = 0
    out: dict[str, object] = field(default_factory=dict[str, object])
    done: asyncio.Event | None = None
    tasks: set[asyncio.Task[None]] = field(default_factory=set[asyncio.Task[None]])

    def imported(self) -> None:
        self.t_import = time.perf_counter() - self.t0
        self.out["import_s"] = round(self.t_import, 4)
        self.out["rss_import_mb"] = mb(_proc.memory_info().rss)

    def spawn(self, coro: Coroutine[object, object, None]) -> None:
        """Runs a coroutine in the background; the loop only keeps weak references to tasks."""
        self.tasks.add(asyncio.create_task(coro))

    def now(self) -> float:
        return round(time.perf_counter() - self.t0, 4)

    def ready(self) -> None:
        _ = self.out.setdefault("ready_event_s", self.now())

    def mark(self) -> bool:
        """Counts a !mark; True once every shard has sent one."""
        self.marks += 1
        if self.marks < self.a.shards:
            return False
        self.out["mark_s"] = self.now()
        self.out["rss_mark_mb"] = mb(_proc.memory_info().rss)
        self.out["cpu_mark_s"] = round(sum(_proc.cpu_times()[:2]), 3)
        return True

    def finish(self) -> None:
        self.out["done_s"] = self.now()
        self.out["rss_done_mb"] = mb(_proc.memory_info().rss)
        if self.done is not None:
            self.done.set()

    def emit(self, counts: dict[str, int]) -> None:
        self.out["peak_mb"] = mb(peak())
        self.out["cpu_s"] = round(sum(_proc.cpu_times()[:2]), 3)
        self.out["messages_seen"] = self.messages
        self.out["pings_seen"] = self.pings
        self.out["cache"] = counts
        self.out["lib"] = self.lib
        print("RESULT " + json.dumps(self.out), flush=True)
        sys.stdout.flush()
        os._exit(0)


def latency_summary(ns: list[int]) -> dict[str, float]:
    ns.sort()
    return {
        "n": len(ns),
        "p50_us": round(ns[len(ns) // 2] / 1000, 2),
        "p99_us": round(ns[int(len(ns) * 0.99)] / 1000, 2),
        "max_us": round(ns[-1] / 1000, 2),
    }


SLOW_CALL_S = 0.005


async def rest_test(run: Run, fetch: Callable[[], Awaitable[object]], rounds: int = 20, per_round: int = 25) -> None:
    """Sequential calls in bursts that stay under Discord's 50 requests/second global limit."""
    _ = await fetch()  # warm the connection pool and route bucket
    await asyncio.sleep(1.1)  # so the warm-up call does not count against the first second
    lat: list[float] = []
    cpu0 = sum(_proc.cpu_times()[:2])
    for _r in range(rounds):
        start = time.perf_counter()
        for _ in range(per_round):
            t = time.perf_counter()
            _ = await fetch()
            lat.append(time.perf_counter() - t)
        await asyncio.sleep(max(0.0, 0.65 - (time.perf_counter() - start)))
    cpu = sum(_proc.cpu_times()[:2]) - cpu0
    lat.sort()
    run.out["rest"] = {
        "n": len(lat),
        "p50_us": round(statistics.median(lat) * 1e6),
        "p90_us": round(lat[int(len(lat) * 0.9)] * 1e6),
        "p99_us": round(lat[int(len(lat) * 0.99)] * 1e6),
        "mean_us": round(statistics.fmean(lat) * 1e6),
        "max_us": round(lat[-1] * 1e6),
        "over_5ms": sum(x > SLOW_CALL_S for x in lat),
        "cpu_per_call_us": round(cpu / len(lat) * 1e6),
    }


async def watchdog(run: Run) -> None:
    await asyncio.sleep(run.a.timeout)
    run.out["error"] = (
        f"timed out after {run.a.timeout}s (marks={run.marks}, messages={run.messages}, pings={run.pings})"
    )
    run.emit({})
