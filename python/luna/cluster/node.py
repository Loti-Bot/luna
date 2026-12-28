"""``luna-node``: runs a supervisor's clusters on another server.

It only ever runs its own ``command``: the supervisor chooses which shards, never what code.
"""

from __future__ import annotations

import argparse
import asyncio
import contextlib
import logging
import os
import signal
import socket
import ssl as _ssl
import tempfile
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field, replace
from pathlib import Path

import msgspec

from luna.cluster.link import (
    MIN_SECRET,
    Kill,
    Link,
    LinkError,
    NodeHello,
    NodeMessage,
    Ping,
    Pong,
    Refused,
    Spawn,
    Spawned,
    SpawnFailed,
    SupervisorOrder,
    ToWorker,
    WorkerExited,
    WorkerOutput,
    mesh_secret,
    open_link,
)
from luna.cluster.mesh import MeshSettings
from luna.cluster.protocol import Freeze, Start, decode_supervisor, encode, spawn_worker

__all__ = ("NodeAgent", "main")

_log = logging.getLogger("luna.cluster.node")
_LINK_TIMEOUT = 20.0


class RefusedError(ConnectionError):
    pass


@dataclass(slots=True, eq=False)
class _Worker:
    key: str
    process: asyncio.subprocess.Process
    relay: asyncio.Task[None] | None = None


@dataclass(slots=True)
class NodeAgent:
    host: str
    port: int
    secret: bytes
    command: Sequence[str]
    name: str = field(default_factory=socket.gethostname)
    capacity: int = field(default_factory=lambda: os.cpu_count() or 1)
    mesh: MeshSettings | None = None
    """Mesh listener settings for workers; its secret is derived from ``secret``."""
    ssl: _ssl.SSLContext | None = None
    server_hostname: str | None = None
    handoff_dir: Path = field(default_factory=lambda: Path(tempfile.mkdtemp(prefix="luna-node-handoff-")))
    env: Mapping[str, str] = field(default_factory=lambda: dict(os.environ))
    close_grace: float = 10.0
    """Seconds workers get to close after losing the supervisor before they are killed. Keep it
    below the supervisor's ``node_grace``, or a cut-off node and its replacement run the same shards."""
    workers: dict[str, _Worker] = field(default_factory=dict[str, _Worker])
    _stopping: bool = False

    def __post_init__(self) -> None:
        if len(self.secret) < MIN_SECRET:
            raise ValueError(f"the cluster secret must be at least {MIN_SECRET} bytes")
        self.handoff_dir.mkdir(mode=0o700, parents=True, exist_ok=True)

    async def run(self) -> None:
        """Connects and serves until :meth:`stop`, reconnecting with backoff."""
        delay = 1.0
        while not self._stopping:
            try:
                link = await open_link(
                    self.host, self.port, self.secret, ssl=self.ssl, server_hostname=self.server_hostname or self.host
                )
            except (OSError, LinkError, TimeoutError) as error:
                _log.warning(
                    "cannot reach the supervisor at %s:%d: %s; retrying in %.0fs", self.host, self.port, error, delay
                )
                await asyncio.sleep(delay)
                delay = min(delay * 2, 30.0)
                continue

            delay = 1.0
            _log.info("connected to the supervisor at %s:%d as %s", self.host, self.port, self.name)
            try:
                await self.serve(link)
            except RefusedError as error:
                _log.error("the supervisor refused this node: %s", error)
                await asyncio.sleep(30)
            finally:
                await link.close()
                await self.release_workers()

    def stop(self) -> None:
        self._stopping = True

    async def serve(self, link: Link[SupervisorOrder, NodeMessage]) -> None:
        mesh = self._mesh(link)
        link.send(NodeHello(self.name, self.capacity))
        while not self._stopping:
            try:
                order = await link.recv(_LINK_TIMEOUT)
            except TimeoutError:
                _log.error("the supervisor stopped answering")
                return
            except LinkError as error:
                _log.error("supervisor link: %s", error)
                return
            if order is None:
                _log.warning("the supervisor closed the link")
                return
            await self._obey(link, order, mesh)

    async def _obey(self, link: Link[SupervisorOrder, NodeMessage], order: SupervisorOrder, mesh: MeshSettings) -> None:
        match order:
            case Ping():
                link.send(Pong())
                await link.drain()
            case Spawn(key=key, env=env):
                await self._spawn(link, key, env, mesh)
            case ToWorker(key=key, line=line):
                self._to_worker(key, bytes(line))
            case Kill(key=key):
                self._kill(key)
            case Refused(reason=reason):
                raise RefusedError(reason)

    def _kill(self, key: str) -> None:
        worker = self.workers.get(key)
        if worker is None:
            return
        with contextlib.suppress(ProcessLookupError):
            worker.process.kill()

    def _mesh(self, link: Link[SupervisorOrder, NodeMessage]) -> MeshSettings:
        base = self.mesh or MeshSettings(secret=b"", host="0.0.0.0")  # noqa: S104 - peers on other hosts dial in
        advertise = base.advertise or link.local_host or socket.getfqdn()
        return replace(base, secret=mesh_secret(self.secret), advertise=advertise)

    async def _spawn(
        self, link: Link[SupervisorOrder, NodeMessage], key: str, env: Mapping[str, str], mesh: MeshSettings
    ) -> None:
        # The mesh variables are this node's own; a supervisor cannot point a worker's mesh elsewhere.
        allowed = {
            name: setting
            for name, setting in env.items()
            if name.startswith("LUNA_") and not name.startswith("LUNA_MESH_")
        }
        try:
            process = await spawn_worker(self.command, {**self.env, **allowed, **mesh.env()})
        except OSError as error:
            link.send(SpawnFailed(key, str(error)))
            return

        worker = _Worker(key, process)
        self.workers[key] = worker
        worker.relay = asyncio.create_task(self._relay(link, worker), name=f"luna-node-{key}")
        link.send(Spawned(key, process.pid))
        _log.info("started %s as pid %d", key, process.pid)

    def _resolve(self, name: str) -> str:
        """Maps a snapshot name from the supervisor into this node's handoff directory."""
        if not name or Path(name).name != name or name in {".", ".."}:
            raise ValueError(f"refusing snapshot name {name!r}")
        return str(self.handoff_dir / name)

    def _to_worker(self, key: str, line: bytes) -> None:
        worker = self.workers.get(key)
        stdin = worker.process.stdin if worker is not None else None
        if stdin is None or stdin.is_closing():
            return
        try:
            message = decode_supervisor(line)
            match message:
                case Freeze(snapshot=str(name)) | Start(snapshot=str(name)):
                    message = msgspec.structs.replace(message, snapshot=self._resolve(name))
                case _:
                    pass
        except (msgspec.DecodeError, ValueError) as error:
            _log.warning("dropping a message for %s: %s", key, error)
            return
        stdin.write(encode(message))

    async def _relay(self, link: Link[SupervisorOrder, NodeMessage], worker: _Worker) -> None:
        stdout = worker.process.stdout
        if stdout is not None:
            while line := await stdout.readline():
                with contextlib.suppress(LinkError):
                    link.send(WorkerOutput(worker.key, msgspec.Raw(line.rstrip(b"\r\n"))))
        code = await worker.process.wait()
        _ = self.workers.pop(worker.key, None)
        _log.info("%s exited with %d", worker.key, code)
        with contextlib.suppress(LinkError):
            link.send(WorkerExited(worker.key, code))

    async def release_workers(self) -> None:
        """Closes every worker's stdin, which tells it the supervisor is gone: it shuts down and
        keeps its sessions."""
        workers = list(self.workers.values())
        for worker in workers:
            if worker.process.stdin is not None:
                worker.process.stdin.close()

        # One deadline for all of them: the supervisor's node_grace runs for the whole node.
        async def release(worker: _Worker) -> None:
            try:
                async with asyncio.timeout(self.close_grace):
                    _ = await worker.process.wait()
            except TimeoutError:
                with contextlib.suppress(ProcessLookupError):
                    worker.process.kill()
                _ = await worker.process.wait()
            if worker.relay is not None:
                _ = worker.relay.cancel()

        _ = await asyncio.gather(*(release(worker) for worker in workers))
        self.workers.clear()


def _address(raw: str, default_port: int) -> tuple[str, int]:
    host, separator, port = raw.rpartition(":")
    if not separator:
        return raw, default_port
    return host.strip("[]"), int(port)


def _ports(raw: str) -> tuple[int, int]:
    low, _, high = raw.partition("-")
    return int(low), int(high or low)


def cluster_secret() -> bytes:
    raw = os.environ.get("LUNA_CLUSTER_SECRET", "")
    if len(raw) < MIN_SECRET:
        raise SystemExit(
            f"set LUNA_CLUSTER_SECRET to a random string of at least {MIN_SECRET} characters, the same on every host"
        )
    return raw.encode()


def client_tls(ca: str | None, cert: str | None, key: str | None) -> _ssl.SSLContext | None:
    if ca is None:
        return None
    context = _ssl.create_default_context(cafile=ca)
    if cert is not None and key is not None:
        context.load_cert_chain(cert, key)
    return context


class _Args(argparse.Namespace):
    connect: str = ""
    name: str | None = None
    capacity: int | None = None
    advertise: str | None = None
    mesh_host: str = "0.0.0.0"  # noqa: S104
    mesh_ports: str = "0"
    tls_cert: str | None = None
    tls_key: str | None = None
    tls_ca: str | None = None
    handoff_dir: str | None = None
    command: list[str]

    def __init__(self) -> None:
        super().__init__()
        self.command = []


def _parse_args() -> _Args:
    parser = argparse.ArgumentParser(prog="luna-node", description="Runs clusters for a remote luna-supervisor.")
    _ = parser.add_argument("--connect", required=True, help="supervisor address, HOST:PORT")
    _ = parser.add_argument("--name", default=None, help="unique node name (default: hostname)")
    _ = parser.add_argument("--capacity", type=int, default=None, help="clusters this host runs (default: CPU count)")
    _ = parser.add_argument(
        "--advertise", default=None, help="host other clusters dial (default: the route to the supervisor)"
    )
    _ = parser.add_argument("--mesh-host", default="0.0.0.0", help="address workers' mesh listeners bind")  # noqa: S104
    _ = parser.add_argument("--mesh-ports", default="0", help="port or LOW-HIGH range for mesh listeners")
    tls = parser.add_argument_group("TLS (both the supervisor link and the mesh)")
    _ = tls.add_argument("--tls-ca", default=None, help="CA that signed the supervisor's and peers' certificates")
    _ = tls.add_argument("--tls-cert", default=None, help="this host's certificate, for the mesh listener")
    _ = tls.add_argument("--tls-key", default=None)
    _ = parser.add_argument("--handoff-dir", default=None)
    _ = parser.add_argument("command", nargs=argparse.REMAINDER)
    args = parser.parse_args(namespace=_Args())

    args.command = [part for part in args.command if part != "--"]
    if not args.command:
        parser.error("give the worker command after --, e.g. -- python bot.py")
    if (args.tls_cert is None) != (args.tls_key is None):
        parser.error("--tls-cert and --tls-key go together")

    return args


async def _run(agent: NodeAgent) -> None:
    loop = asyncio.get_running_loop()
    task = asyncio.create_task(agent.run())

    def stop() -> None:
        agent.stop()
        _ = task.cancel()

    for signum in (signal.SIGINT, signal.SIGTERM):
        with contextlib.suppress(NotImplementedError):
            loop.add_signal_handler(signum, stop)

    with contextlib.suppress(asyncio.CancelledError):
        await task
    await agent.release_workers()


def main() -> None:
    args = _parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")

    host, port = _address(args.connect, 7400)
    # --tls-ca alone secures the supervisor link; the mesh also needs this host's certificate.
    mesh_tls = args.tls_cert is not None and args.tls_key is not None and args.tls_ca is not None
    mesh = MeshSettings(
        secret=b"",
        host=args.mesh_host,
        ports=_ports(args.mesh_ports),
        advertise=args.advertise,
        tls_cert=Path(args.tls_cert) if mesh_tls and args.tls_cert else None,
        tls_key=Path(args.tls_key) if mesh_tls and args.tls_key else None,
        tls_ca=Path(args.tls_ca) if mesh_tls and args.tls_ca else None,
    )
    agent = NodeAgent(
        host,
        port,
        cluster_secret(),
        args.command,
        name=args.name or socket.gethostname(),
        capacity=args.capacity or os.cpu_count() or 1,
        mesh=mesh,
        ssl=client_tls(args.tls_ca, None, None),
        handoff_dir=Path(args.handoff_dir) if args.handoff_dir else Path(tempfile.mkdtemp(prefix="luna-node-handoff-")),
    )

    with contextlib.suppress(KeyboardInterrupt):
        asyncio.run(_run(agent))


if __name__ == "__main__":
    main()
