"""``luna-supervisor --clusters 4 -- python bot.py``

Commands on stdin: ``restart`` (rolling restart onto the current code), ``reshard N``,
``status`` and ``stop``. On POSIX, SIGHUP also triggers a rolling restart.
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
from luna.cluster.supervisor import Supervisor
from luna.cluster.worker import stdin_lines
from luna.models import GatewayBot

__all__ = ("main",)

_log = logging.getLogger("luna.cluster")


class _Args(argparse.Namespace):
    clusters: int = 1
    shards: int | None = None
    max_concurrency: int | None = None
    command: list[str]

    def __init__(self) -> None:
        super().__init__()
        self.command = []


async def _discover(token: str) -> GatewayBot:
    client = RestClient(token)
    response = await client.request("GET", "/gateway/bot", [])
    if response.status != 200:  # noqa: PLR2004
        msg = f"GET /gateway/bot failed with {response.status}"
        raise SystemExit(msg)
    return msgspec.json.decode(response.body, type=GatewayBot, strict=False)


def _stdin_lines(loop: asyncio.AbstractEventLoop, queue: asyncio.Queue[str | None]) -> None:
    for line in stdin_lines():
        _ = loop.call_soon_threadsafe(queue.put_nowait, line.decode(errors="replace").strip())
    _ = loop.call_soon_threadsafe(queue.put_nowait, None)


async def _run(args: _Args, command: list[str]) -> None:
    shards = args.shards
    max_concurrency = args.max_concurrency
    if shards is None or max_concurrency is None:
        token = os.environ.get("DISCORD_TOKEN")
        if not token:
            msg = "set DISCORD_TOKEN, or pass both --shards and --max-concurrency"
            raise SystemExit(msg)
        gateway = await _discover(token)
        shards = shards or gateway.shards
        max_concurrency = max_concurrency or gateway.session_start_limit.max_concurrency
    supervisor = Supervisor(command, clusters=args.clusters, shard_count=shards, max_concurrency=max_concurrency)
    await supervisor.start()
    watcher = asyncio.create_task(supervisor.watch())

    loop = asyncio.get_running_loop()
    queue: asyncio.Queue[str | None] = asyncio.Queue()
    threading.Thread(target=_stdin_lines, args=(loop, queue), daemon=True).start()
    with contextlib.suppress(NotImplementedError, AttributeError):
        loop.add_signal_handler(signal.SIGHUP, lambda: queue.put_nowait("restart"))
    with contextlib.suppress(NotImplementedError):
        loop.add_signal_handler(signal.SIGTERM, lambda: queue.put_nowait("stop"))

    while (line := await queue.get()) is not None:
        match line.split():
            case ["restart"]:
                await supervisor.rolling_restart()
            case ["reshard", count] if count.isdigit():
                await supervisor.reshard(int(count))
            case ["status"]:
                for cid, w in sorted(supervisor.workers.items()):
                    print(f"cluster {cid} gen {w.generation} pid {w.process.pid} shards {list(w.spec.shard_ids)}")  # noqa: T201
            case ["stop"]:
                break
            case []:
                pass
            case _:
                print("commands: restart | reshard N | status | stop")  # noqa: T201
    _ = watcher.cancel()
    await supervisor.stop()


def main() -> None:
    parser = argparse.ArgumentParser(prog="luna-supervisor")
    _ = parser.add_argument("--clusters", type=int, default=1)
    _ = parser.add_argument("--shards", type=int, default=None)
    _ = parser.add_argument("--max-concurrency", type=int, default=None)
    _ = parser.add_argument("command", nargs=argparse.REMAINDER)
    args = parser.parse_args(namespace=_Args())
    command = [c for c in args.command if c != "--"]
    if not command:
        parser.error("give the worker command after --, e.g. -- python bot.py")
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    asyncio.run(_run(args, command))


if __name__ == "__main__":
    main()
