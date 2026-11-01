"""``luna-supervisor --clusters 4 -- python bot.py``

Commands on stdin: ``restart`` (rolling restart onto the current code), ``reshard N``,
``scale`` (run an autoscale check now), ``status`` and ``stop``. On POSIX, SIGHUP also
triggers a rolling restart.

``--autoscale`` follows Discord's recommended shard count; with ``--shards-per-cluster`` the
cluster count follows too. See :mod:`luna.cluster.autoscale`.
"""

from __future__ import annotations

import argparse
import asyncio
import contextlib
import logging
import os
import signal
import threading

import msgspec

from luna._native import RestClient
from luna.cluster.autoscale import AutoScalePolicy, AutoScaler
from luna.cluster.supervisor import Supervisor
from luna.cluster.worker import stdin_lines
from luna.models import GatewayBot

__all__ = ("main",)

_log = logging.getLogger("luna.cluster")


class _Args(argparse.Namespace):
    clusters: int | None = None
    shards: int | None = None
    max_concurrency: int | None = None
    autoscale: bool = False
    shards_per_cluster: int | None = None
    autoscale_interval: float = 1800.0
    headroom: float = 0.0
    min_shards: int = 1
    max_shards: int | None = None
    scale_down: bool = False
    command: list[str]

    def __init__(self) -> None:
        super().__init__()
        self.command = []


class GatewayLookupError(RuntimeError):
    pass


async def _discover(client: RestClient) -> GatewayBot:
    response = await client.request("GET", "/gateway/bot", [])
    if response.status != 200:  # noqa: PLR2004
        msg = f"GET /gateway/bot failed with {response.status}"
        raise GatewayLookupError(msg)
    return msgspec.json.decode(response.body, type=GatewayBot, strict=False)


def _policy(args: _Args) -> AutoScalePolicy:
    return AutoScalePolicy(
        interval=args.autoscale_interval,
        shards_per_cluster=args.shards_per_cluster,
        headroom=args.headroom,
        min_shards=args.min_shards,
        max_shards=args.max_shards,
        scale_down=args.scale_down,
    )


def _stdin_lines(loop: asyncio.AbstractEventLoop, queue: asyncio.Queue[str | None]) -> None:
    for line in stdin_lines():
        _ = loop.call_soon_threadsafe(queue.put_nowait, line.decode(errors="replace").strip())
    _ = loop.call_soon_threadsafe(queue.put_nowait, None)


async def _supervisor(args: _Args, command: list[str], client: RestClient | None) -> Supervisor:
    shards = args.shards
    max_concurrency = args.max_concurrency
    if shards is None or max_concurrency is None:
        if client is None:
            msg = "set DISCORD_TOKEN, or pass both --shards and --max-concurrency"
            raise SystemExit(msg)
        try:
            gateway = await _discover(client)
        except GatewayLookupError as e:
            raise SystemExit(str(e)) from e
        shards = shards or gateway.shards
        max_concurrency = max_concurrency or gateway.session_start_limit.max_concurrency
    clusters = args.clusters
    if clusters is None:
        clusters = -(-shards // args.shards_per_cluster) if args.shards_per_cluster else 1
    return Supervisor(command, clusters=clusters, shard_count=shards, max_concurrency=max_concurrency)


async def _handle(line: str, supervisor: Supervisor, scaler: AutoScaler | None) -> bool:
    """Runs one stdin command; ``False`` means stop."""
    match line.split():
        case ["restart"]:
            await supervisor.rolling_restart()
        case ["reshard", count] if count.isdigit():
            _ = await supervisor.reshard(int(count))
        case ["scale"] if scaler is not None:
            try:
                decision = await scaler.check(force=True)
            except GatewayLookupError as e:
                print(f"autoscale check failed: {e}")  # noqa: T201
            else:
                print(decision.reason if decision else "no scaling needed")  # noqa: T201
        case ["status"]:
            for cid, w in sorted(supervisor.workers.items()):
                print(f"cluster {cid} gen {w.generation} pid {w.process.pid} shards {list(w.spec.shard_ids)}")  # noqa: T201
        case ["stop"]:
            return False
        case []:
            pass
        case _:
            print("commands: restart | reshard N | scale | status | stop")  # noqa: T201
    return True


async def _run(args: _Args, command: list[str]) -> None:
    token = os.environ.get("DISCORD_TOKEN")
    client = RestClient(token) if token else None
    if args.autoscale and client is None:
        msg = "--autoscale needs DISCORD_TOKEN to read the recommended shard count"
        raise SystemExit(msg)
    supervisor = await _supervisor(args, command, client)
    await supervisor.start()
    watcher = asyncio.create_task(supervisor.watch())
    scaler: AutoScaler | None = None
    scaling: asyncio.Task[None] | None = None
    if args.autoscale and client is not None:
        scaler = AutoScaler(supervisor, lambda: _discover(client), _policy(args))
        scaling = asyncio.create_task(scaler.run())

    loop = asyncio.get_running_loop()
    queue: asyncio.Queue[str | None] = asyncio.Queue()
    threading.Thread(target=_stdin_lines, args=(loop, queue), daemon=True).start()
    with contextlib.suppress(NotImplementedError, AttributeError):
        loop.add_signal_handler(signal.SIGHUP, lambda: queue.put_nowait("restart"))
    with contextlib.suppress(NotImplementedError):
        loop.add_signal_handler(signal.SIGTERM, lambda: queue.put_nowait("stop"))

    while (line := await queue.get()) is not None and await _handle(line, supervisor, scaler):
        pass
    if scaling is not None:
        _ = scaling.cancel()
    _ = watcher.cancel()
    await supervisor.stop()


def main() -> None:
    parser = argparse.ArgumentParser(prog="luna-supervisor")
    _ = parser.add_argument(
        "--clusters", type=int, default=None, help="default 1, or derived from --shards-per-cluster"
    )
    _ = parser.add_argument("--shards", type=int, default=None)
    _ = parser.add_argument("--max-concurrency", type=int, default=None)
    scaling = parser.add_argument_group("autoscaling")
    _ = scaling.add_argument("--autoscale", action="store_true", help="reshard as Discord's recommendation grows")
    _ = scaling.add_argument("--shards-per-cluster", type=int, default=None)
    _ = scaling.add_argument("--autoscale-interval", type=float, default=1800.0, help="seconds between checks")
    _ = scaling.add_argument("--headroom", type=float, default=0.0, help="spare fraction above the recommendation")
    _ = scaling.add_argument("--min-shards", type=int, default=1)
    _ = scaling.add_argument("--max-shards", type=int, default=None)
    _ = scaling.add_argument("--scale-down", action="store_true", help="also shrink when the recommendation drops")
    _ = parser.add_argument("command", nargs=argparse.REMAINDER)
    args = parser.parse_args(namespace=_Args())
    command = [c for c in args.command if c != "--"]
    if not command:
        parser.error("give the worker command after --, e.g. -- python bot.py")
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    asyncio.run(_run(args, command))


if __name__ == "__main__":
    main()
