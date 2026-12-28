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

SLOW_CALL_S = 0.005

# Nothing in a benchmark run may reach the real Discord: refuse to resolve any other host.
_getaddrinfo = socket.getaddrinfo


def _local_only(host, *rest, **kwargs):  # noqa: ANN001, ANN002, ANN003, ANN202
    if host not in {"127.0.0.1", "localhost", None, b"127.0.0.1"}:
        msg = f"benchmark tried to reach {host!r}"
        raise OSError(msg)
    return _getaddrinfo(host, *rest, **kwargs)


socket.getaddrinfo = _local_only


def args() -> argparse.Namespace:
    parser = argparse.ArgumentParser()
    parser.add_argument("--port", type=int, default=8765)
    parser.add_argument("--shards", type=int, default=1)
    parser.add_argument("--pings", type=int, default=0, help="!ping commands expected before !done")
    parser.add_argument("--listen", action="store_true", help="add an on_message listener that counts every message")
    parser.add_argument("--rest", action="store_true", help="run the REST latency test after !mark")
    parser.add_argument("--channel", type=int, default=0)
    parser.add_argument("--stream", action="store_true", help="wait for !done after !mark")
    parser.add_argument("--timeout", type=float, default=300)
    parser.add_argument("--latency", action="store_true", help="time each gateway dispatch (Luna only)")
    return parser.parse_args()


def mb(byte_count: int) -> float:
    return round(byte_count / 1_048_576, 1)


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
    started_at: float
    options: argparse.Namespace
    lib: str
    import_s: float = 0
    marks: int = 0
    messages: int = 0
    pings: int = 0
    report: dict[str, object] = field(default_factory=dict[str, object])
    done: asyncio.Event | None = None
    tasks: set[asyncio.Task[None]] = field(default_factory=set[asyncio.Task[None]])

    def imported(self) -> None:
        self.import_s = time.perf_counter() - self.started_at
        self.report["import_s"] = round(self.import_s, 4)
        self.report["rss_import_mb"] = mb(_proc.memory_info().rss)

    def spawn(self, coro: Coroutine[object, object, None]) -> None:
        """Holds the task, because the loop only keeps weak references."""
        self.tasks.add(asyncio.create_task(coro))

    def now(self) -> float:
        return round(time.perf_counter() - self.started_at, 4)

    def ready(self) -> None:
        _ = self.report.setdefault("ready_event_s", self.now())

    def mark(self) -> bool:
        """Counts a !mark; True once every shard has sent one."""
        self.marks += 1
        if self.marks < self.options.shards:
            return False
        self.report["mark_s"] = self.now()
        self.report["rss_mark_mb"] = mb(_proc.memory_info().rss)
        self.report["cpu_mark_s"] = round(sum(_proc.cpu_times()[:2]), 3)
        return True

    def finish(self) -> None:
        self.report["done_s"] = self.now()
        self.report["rss_done_mb"] = mb(_proc.memory_info().rss)
        if self.done is not None:
            self.done.set()

    def emit(self, counts: dict[str, int]) -> None:
        self.report["peak_mb"] = mb(peak())
        self.report["cpu_s"] = round(sum(_proc.cpu_times()[:2]), 3)
        self.report["messages_seen"] = self.messages
        self.report["pings_seen"] = self.pings
        self.report["cache"] = counts
        self.report["lib"] = self.lib
        print("RESULT " + json.dumps(self.report), flush=True)
        sys.stdout.flush()
        os._exit(0)


def latency_summary(durations_ns: list[int]) -> dict[str, float]:
    durations_ns.sort()
    return {
        "n": len(durations_ns),
        "p50_us": round(durations_ns[len(durations_ns) // 2] / 1000, 2),
        "p99_us": round(durations_ns[int(len(durations_ns) * 0.99)] / 1000, 2),
        "max_us": round(durations_ns[-1] / 1000, 2),
    }


async def rest_test(run: Run, fetch: Callable[[], Awaitable[object]], rounds: int = 20, per_round: int = 25) -> None:
    """Sequential calls in bursts that stay under Discord's 50 requests/second global limit."""
    _ = await fetch()  # warm the connection pool and route bucket
    await asyncio.sleep(1.1)  # so the warm-up call does not count against the first second

    latencies: list[float] = []
    cpu_before = sum(_proc.cpu_times()[:2])

    for _round in range(rounds):
        start = time.perf_counter()
        for _ in range(per_round):
            call_started = time.perf_counter()
            _ = await fetch()
            latencies.append(time.perf_counter() - call_started)

        await asyncio.sleep(max(0.0, 0.65 - (time.perf_counter() - start)))

    cpu = sum(_proc.cpu_times()[:2]) - cpu_before
    latencies.sort()

    run.report["rest"] = {
        "n": len(latencies),
        "p50_us": round(statistics.median(latencies) * 1e6),
        "p90_us": round(latencies[int(len(latencies) * 0.9)] * 1e6),
        "p99_us": round(latencies[int(len(latencies) * 0.99)] * 1e6),
        "mean_us": round(statistics.fmean(latencies) * 1e6),
        "max_us": round(latencies[-1] * 1e6),
        "over_5ms": sum(latency > SLOW_CALL_S for latency in latencies),
        "cpu_per_call_us": round(cpu / len(latencies) * 1e6),
    }


async def watchdog(run: Run) -> None:
    await asyncio.sleep(run.options.timeout)
    run.report["error"] = (
        f"timed out after {run.options.timeout}s (marks={run.marks}, messages={run.messages}, pings={run.pings})"
    )
    run.emit({})
