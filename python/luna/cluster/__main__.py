"""``luna-supervisor --clusters 4 -- python bot.py``

Commands on stdin: ``restart`` (rolling restart onto the current code), ``reshard N``,
``scale`` (run an autoscale check now), ``status`` (readable), ``health`` (one JSON line, see
:class:`luna.cluster.Health`) and ``stop``. On POSIX, SIGHUP also triggers a rolling restart.

``--autoscale`` follows Discord's recommended shard count; with ``--shards-per-cluster`` the
cluster count follows too. See :mod:`luna.cluster.autoscale`.

Several servers: ``--listen 0.0.0.0:7400`` accepts ``luna-node`` agents (see
:mod:`luna.cluster.node`), authenticated with ``LUNA_CLUSTER_SECRET``. ``--local-capacity``
caps the clusters run on this host; it defaults to 0 when listening, so this host only
coordinates. ``status`` lists nodes and where each cluster runs.

As a service (systemd, containers) stdin is closed, which would mean ``stop``: pass
``--control /run/luna/control`` to read commands from that FIFO instead, e.g.
``echo restart > /run/luna/control``.

SIGTERM, Ctrl+C and, on Windows, Ctrl+Break stop it cleanly: every worker closes its shards,
writes its snapshot and exits (see :meth:`Supervisor.stop`). Workers run in their own process
group, so a terminal's Ctrl+C reaches only the supervisor. A second Ctrl+C exits at once; the
workers then see their stdin close and shut down by themselves.
"""

from __future__ import annotations

import argparse
import asyncio
import contextlib
import logging
import os
import signal
import ssl
import stat
import sys
import threading
from collections.abc import Callable
from pathlib import Path
from types import FrameType

import msgspec

from luna._native import RestClient
from luna.cluster.autoscale import AutoScalePolicy, AutoScaler
from luna.cluster.mesh import MeshSettings
from luna.cluster.node import cluster_secret
from luna.cluster.supervisor import Supervisor, WorkerError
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
    listen: str | None = None
    local_capacity: int | None = None
    advertise: str | None = None
    mesh_host: str | None = None
    mesh_ports: str = "0"
    tls_cert: str | None = None
    tls_key: str | None = None
    tls_ca: str | None = None
    node_grace: float = 15.0
    control: str | None = None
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


def _control_lines(path: Path, loop: asyncio.AbstractEventLoop, queue: asyncio.Queue[str | None]) -> None:
    """Reads commands from a FIFO, reopening it after each writer, so ``echo status > FIFO``
    works any number of times and the supervisor never stops because input ended."""
    while True:
        fd = os.open(path, os.O_RDONLY)
        buffer = bytearray()
        while chunk := os.read(fd, 65536):
            buffer += chunk
        os.close(fd)
        for line in bytes(buffer).splitlines():
            _ = loop.call_soon_threadsafe(queue.put_nowait, line.decode(errors="replace").strip())


def _open_control(path: Path) -> None:
    mkfifo = getattr(os, "mkfifo", None)
    if not callable(mkfifo):
        msg = "--control needs a POSIX system"
        raise SystemExit(msg)
    if not path.exists():
        path.parent.mkdir(parents=True, exist_ok=True)
        # Only the supervisor's user may send it commands.
        _ = mkfifo(path, 0o600)
    # Whatever is there is about to be read as operator commands. It has to be a pipe this user
    # owns and nobody else can write: a file or a pipe somebody else left would be theirs to fill.
    found = os.lstat(path)
    if not stat.S_ISFIFO(found.st_mode) or found.st_uid != os.geteuid() or found.st_mode & 0o077:
        msg = f"{path} must be a FIFO owned by this user with mode 0600; remove it and start again"
        raise SystemExit(msg)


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
    listening = args.listen is not None
    secret = cluster_secret() if listening or os.environ.get("LUNA_CLUSTER_SECRET") else None
    low, _, high = args.mesh_ports.partition("-")
    # The mesh needs all three files; a certificate alone only secures --listen.
    mesh_tls = args.tls_cert is not None and args.tls_key is not None and args.tls_ca is not None
    mesh = MeshSettings(
        secret=b"",
        # Remote clusters must reach this host's workers, so listen on every interface then.
        host=args.mesh_host or ("0.0.0.0" if listening else "127.0.0.1"),  # noqa: S104
        ports=(int(low), int(high or low)),
        advertise=args.advertise,
        tls_cert=Path(args.tls_cert) if mesh_tls and args.tls_cert else None,
        tls_key=Path(args.tls_key) if mesh_tls and args.tls_key else None,
        tls_ca=Path(args.tls_ca) if mesh_tls and args.tls_ca else None,
    )
    return Supervisor(
        command,
        clusters=clusters,
        shard_count=shards,
        max_concurrency=max_concurrency,
        secret=secret,
        local_capacity=args.local_capacity if args.local_capacity is not None else (0 if listening else None),
        mesh=mesh,
        node_grace=args.node_grace,
    )


def _server_tls(args: _Args) -> ssl.SSLContext | None:
    if args.tls_cert is None or args.tls_key is None:
        return None
    context = ssl.create_default_context(ssl.Purpose.CLIENT_AUTH)
    context.load_cert_chain(args.tls_cert, args.tls_key)
    return context


async def _scale(scaler: AutoScaler) -> str:
    try:
        decision = await scaler.check(force=True)
    except GatewayLookupError as e:
        return f"autoscale check failed: {e}"
    return decision.reason if decision else "no scaling needed"


async def _handle(line: str, supervisor: Supervisor, scaler: AutoScaler | None) -> bool:
    """Runs one stdin command; ``False`` means stop."""
    match line.split():
        case ["restart"]:
            _ = await supervisor.rolling_restart()
        case ["reshard", count] if count.isdigit():
            _ = await supervisor.reshard(int(count))
        case ["scale"] if scaler is not None:
            print(await _scale(scaler))  # noqa: T201
        case ["status"]:
            print("\n".join(supervisor.status()))  # noqa: T201
        case ["health"]:
            print(msgspec.json.encode(supervisor.health()).decode(), flush=True)  # noqa: T201
        case ["stop"]:
            return False
        case []:
            pass
        case _:
            print("commands: restart | reshard N | scale | status | health | stop")  # noqa: T201
    return True


def _on_stop_signals(loop: asyncio.AbstractEventLoop, stop: Callable[[], None]) -> None:
    """Runs ``stop`` on SIGTERM, Ctrl+C or Ctrl+Break. After the first Ctrl+C the default
    handler is back, so a second one interrupts at once."""
    wanted: list[signal.Signals] = [signal.SIGTERM, signal.SIGINT]
    if sys.platform == "win32":
        wanted.append(signal.SIGBREAK)

    def on_signal(signum: int) -> None:
        stop()
        if signum == signal.SIGINT:
            if sys.platform == "win32":
                _ = signal.signal(signal.SIGINT, signal.default_int_handler)
            else:
                _ = loop.remove_signal_handler(signal.SIGINT)

    for sig in wanted:
        if sys.platform == "win32":
            # No loop signal handlers on Windows; the proactor loop still wakes for them.
            def handler(signum: int, frame: FrameType | None) -> None:
                del frame
                _ = loop.call_soon_threadsafe(on_signal, signum)

            _ = signal.signal(sig, handler)
        else:
            loop.add_signal_handler(sig, on_signal, sig)


async def _bring_up(args: _Args, supervisor: Supervisor) -> bool:
    """Listens for nodes and starts the clusters. ``False`` if a stop came first."""
    if args.listen is not None:
        host, _, port = args.listen.rpartition(":")
        _ = await supervisor.listen(host.strip("[]") or "0.0.0.0", int(port), ssl=_server_tls(args))  # noqa: S104
    try:
        await supervisor.start()
    except WorkerError as e:
        if supervisor.health().stopping:
            return False
        raise SystemExit(str(e)) from e
    return True


def _read_commands(args: _Args, loop: asyncio.AbstractEventLoop, queue: asyncio.Queue[str | None]) -> None:
    if args.control is not None:
        control = Path(args.control)
        _open_control(control)
        threading.Thread(target=_control_lines, args=(control, loop, queue), daemon=True).start()
    else:
        threading.Thread(target=_stdin_lines, args=(loop, queue), daemon=True).start()


async def _run(args: _Args, command: list[str]) -> None:
    token = os.environ.get("DISCORD_TOKEN")
    client = RestClient(token) if token else None
    if args.autoscale and client is None:
        msg = "--autoscale needs DISCORD_TOKEN to read the recommended shard count"
        raise SystemExit(msg)
    supervisor = await _supervisor(args, command, client)
    loop = asyncio.get_running_loop()
    queue: asyncio.Queue[str | None] = asyncio.Queue()
    stopping: list[asyncio.Task[None]] = []

    def request_stop() -> None:
        # Starts draining at once, even while start() or a restart is still running.
        if not stopping:
            stopping.append(loop.create_task(supervisor.stop()))
        queue.put_nowait("stop")

    _on_stop_signals(loop, request_stop)
    with contextlib.suppress(NotImplementedError, AttributeError):
        loop.add_signal_handler(signal.SIGHUP, lambda: queue.put_nowait("restart"))

    watcher: asyncio.Task[None] | None = None
    scaling: asyncio.Task[None] | None = None
    try:
        if not await _bring_up(args, supervisor):
            return
        watcher = asyncio.create_task(supervisor.watch())
        scaler: AutoScaler | None = None
        if args.autoscale and client is not None:
            scaler = AutoScaler(supervisor, lambda: _discover(client), _policy(args))
            scaling = asyncio.create_task(scaler.run())

        _read_commands(args, loop, queue)
        while (line := await queue.get()) is not None and await _handle(line, supervisor, scaler):
            pass
    finally:
        for task in (scaling, watcher):
            if task is not None:
                _ = task.cancel()
        if stopping:
            await stopping[0]
        else:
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
    hosts = parser.add_argument_group("several servers (needs LUNA_CLUSTER_SECRET)")
    _ = hosts.add_argument("--listen", default=None, help="accept luna-node agents on HOST:PORT")
    _ = hosts.add_argument(
        "--local-capacity", type=int, default=None, help="clusters run on this host (default: all, or 0 with --listen)"
    )
    _ = hosts.add_argument("--advertise", default=None, help="host remote clusters dial to reach this host's workers")
    _ = hosts.add_argument("--mesh-host", default=None, help="address local mesh listeners bind")
    _ = hosts.add_argument("--mesh-ports", default="0", help="port or LOW-HIGH range for local mesh listeners")
    _ = hosts.add_argument("--node-grace", type=float, default=15.0, help="seconds before a lost node's clusters move")
    _ = parser.add_argument(
        "--control", default=None, help="read commands from this FIFO instead of stdin (for running as a service)"
    )
    _ = hosts.add_argument("--tls-cert", default=None, help="certificate for --listen and the mesh")
    _ = hosts.add_argument("--tls-key", default=None)
    _ = hosts.add_argument("--tls-ca", default=None, help="CA that signed every host's certificate (mesh TLS)")
    _ = parser.add_argument("command", nargs=argparse.REMAINDER)
    args = parser.parse_args(namespace=_Args())
    command = [c for c in args.command if c != "--"]
    if not command:
        parser.error("give the worker command after --, e.g. -- python bot.py")
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    with contextlib.suppress(KeyboardInterrupt):
        asyncio.run(_run(args, command))


if __name__ == "__main__":
    main()
