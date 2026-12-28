"""Runs a bot as several worker processes, on one host or many, and replaces them without downtime."""

from __future__ import annotations

import asyncio
import contextlib
import itertools
import logging
import os
import secrets
import ssl as _ssl
import tempfile
import time
from abc import ABC, abstractmethod
from collections import Counter
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass, field, replace
from pathlib import Path
from typing import Literal, override

import msgspec

from luna._native import plan_clusters
from luna.cluster.link import (
    LINK_LIMIT,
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
    accept_link,
    mesh_secret,
)
from luna.cluster.mesh import MeshSettings
from luna.cluster.protocol import (
    DISPATCH_ACK,
    Booted,
    Command,
    DispatchSet,
    Freeze,
    Frozen,
    Peer,
    Peers,
    Ready,
    Reply,
    SetDispatch,
    Shutdown,
    Start,
    Started,
    Stopped,
    SupervisorMessage,
    WorkerMessage,
    decode_worker,
    encode,
    spawn_worker,
)

__all__ = (
    "ClusterSpec",
    "Health",
    "LocalNode",
    "Node",
    "NodeHealth",
    "RemoteNode",
    "RemoteWorker",
    "Supervisor",
    "Worker",
    "WorkerError",
    "WorkerHealth",
    "WorkerPhase",
    "WorkerProcess",
)

_log = logging.getLogger("luna.cluster")
# Identify buckets are shared across processes; a new cluster waits out the 5 second window.
_IDENTIFY_GAP = 5.5
_HEARTBEAT = 5.0
_LINK_TIMEOUT = 20.0
_WATCH_EVERY = 2.0
LOCAL = "local"

type WorkerPhase = Literal["spawned", "booted", "starting", "connecting", "ready", "frozen", "stopped", "exited"]
"""``starting`` once told to start, ``connecting`` while its shards identify or resume, ``ready``
once all of them are."""


class WorkerError(RuntimeError):
    pass


def _why(error: BaseException) -> str:
    return str(error) or type(error).__name__


@dataclass(frozen=True, slots=True)
class ClusterSpec:
    cluster_id: int
    shard_ids: tuple[int, ...]
    shard_count: int


@dataclass(slots=True, eq=False)
class Worker(ABC):
    spec: ClusterSpec
    generation: int
    node: str
    inbox: asyncio.Queue[WorkerMessage | None] = field(default_factory=asyncio.Queue[WorkerMessage | None])
    mesh: str | None = None
    """``host:port`` of its mesh node, known once it has booted."""
    lost_at: float | None = None
    """When the node running it dropped off; ``None`` while it is reachable."""
    phase: WorkerPhase = "spawned"
    features: frozenset[str] = frozenset()
    ready_shards: tuple[int, ...] = ()
    spawned_at: float = field(default_factory=time.monotonic)
    start_sent_at: float | None = None
    exited_at: float | None = None

    @property
    @abstractmethod
    def pid(self) -> int | None: ...

    @property
    @abstractmethod
    def returncode(self) -> int | None: ...

    @abstractmethod
    def send(self, message: SupervisorMessage) -> None: ...

    @abstractmethod
    def kill(self) -> None: ...

    @abstractmethod
    async def exited(self) -> None: ...

    def mark_lost(self) -> None:
        self.lost_at = time.monotonic()

    def deliver(self, message: WorkerMessage | None) -> None:
        match message:
            case Booted(mesh=mesh, features=features):
                self.mesh = mesh
                self.features = frozenset(features)
                self.phase = "booted"
            case Started():
                self.phase = "connecting"
            case Ready(shard_ids=shard_ids):
                self.phase = "ready"
                self.ready_shards = tuple(shard_ids)
            case Frozen():
                self.phase = "frozen"
                self.ready_shards = ()
            case Stopped():
                self.phase = "stopped"
                self.ready_shards = ()
            case None:
                self.phase = "exited"
                self.ready_shards = ()
                self.exited_at = time.monotonic()
            case _:
                pass
        self.inbox.put_nowait(message)

    def send_start(self, message: Start) -> None:
        self.send(message)
        self.phase = "starting"
        self.start_sent_at = time.monotonic()

    async def expect[M: WorkerMessage](self, kind: type[M], within: float) -> M:
        async with asyncio.timeout(within):
            while True:
                message = await self.inbox.get()
                if message is None:
                    raise WorkerError(f"cluster {self.spec.cluster_id} exited while waiting for {kind.__name__}")
                if isinstance(message, kind):
                    return message

    async def wait(self, within: float) -> None:
        try:
            async with asyncio.timeout(within):
                await self.exited()
        except TimeoutError:
            self.kill()
            with contextlib.suppress(TimeoutError):
                async with asyncio.timeout(10):
                    await self.exited()


@dataclass(slots=True, eq=False)
class WorkerProcess(Worker):
    """A worker running as a child process of the supervisor."""

    process: asyncio.subprocess.Process | None = None
    reader: asyncio.Task[None] | None = None

    def _started_process(self) -> asyncio.subprocess.Process:
        assert self.process is not None
        return self.process

    @property
    @override
    def pid(self) -> int | None:
        return self._started_process().pid

    @property
    @override
    def returncode(self) -> int | None:
        return self._started_process().returncode

    @override
    def send(self, message: SupervisorMessage) -> None:
        stdin = self._started_process().stdin
        if stdin is None or stdin.is_closing():
            raise WorkerError(f"cluster {self.spec.cluster_id} is not accepting messages")
        stdin.write(encode(message))

    @override
    def kill(self) -> None:
        with contextlib.suppress(ProcessLookupError):
            self._started_process().kill()

    @override
    async def exited(self) -> None:
        _ = await self._started_process().wait()

    async def read_loop(self) -> None:
        stdout = self._started_process().stdout
        if stdout is None:
            return
        while line := await stdout.readline():
            try:
                self.deliver(decode_worker(line))
            except msgspec.DecodeError:
                _log.warning("cluster %d wrote a malformed protocol line", self.spec.cluster_id)
        self.deliver(None)


@dataclass(slots=True, eq=False)
class RemoteWorker(Worker):
    """A worker started by a ``luna-node`` agent; its protocol travels over the node's link."""

    key: str = ""
    remote: RemoteNode | None = None
    remote_pid: int | None = None
    code: int | None = None
    done: asyncio.Event = field(default_factory=asyncio.Event)

    @property
    @override
    def pid(self) -> int | None:
        return self.remote_pid

    @property
    @override
    def returncode(self) -> int | None:
        return self.code

    @override
    def send(self, message: SupervisorMessage) -> None:
        if self.remote is None or self.code is not None:
            raise WorkerError(f"cluster {self.spec.cluster_id} is not accepting messages")
        # Snapshot paths are local to the node; it resolves the name inside its own handoff dir.
        match message:
            case Freeze(snapshot=str(path)) | Start(snapshot=str(path)):
                message = msgspec.structs.replace(message, snapshot=Path(path).name)
            case _:
                pass
        try:
            self.remote.link.send(ToWorker(self.key, msgspec.Raw(encode(message).rstrip(b"\n"))))
        except LinkError as error:
            raise WorkerError(str(error)) from error

    @override
    def kill(self) -> None:
        if self.remote is not None and self.code is None:
            with contextlib.suppress(LinkError):
                self.remote.link.send(Kill(self.key))

    @override
    async def exited(self) -> None:
        _ = await self.done.wait()

    def finish(self, code: int, *, lost: bool = False) -> None:
        if self.code is not None:
            return
        self.code = code
        if lost:
            self.mark_lost()
        self.done.set()
        self.deliver(None)


class Node(ABC):
    name: str
    capacity: int

    def __init__(self, name: str, capacity: int) -> None:
        self.name = name
        self.capacity = capacity

    @property
    def alive(self) -> bool:
        return True

    @abstractmethod
    async def spawn(self, spec: ClusterSpec, generation: int, env: Mapping[str, str]) -> Worker: ...


class LocalNode(Node):
    command: tuple[str, ...]
    env: dict[str, str]
    mesh: MeshSettings

    def __init__(self, command: Sequence[str], env: Mapping[str, str], mesh: MeshSettings, capacity: int) -> None:
        super().__init__(LOCAL, capacity)
        self.command = tuple(command)
        self.env = dict(env)
        self.mesh = mesh

    @override
    async def spawn(self, spec: ClusterSpec, generation: int, env: Mapping[str, str]) -> Worker:
        process = await spawn_worker(self.command, {**self.env, **env, **self.mesh.env()})
        worker = WorkerProcess(spec, generation, self.name, process=process)
        worker.reader = asyncio.create_task(worker.read_loop(), name=f"luna-cluster-{spec.cluster_id}-reader")
        return worker


class RemoteNode(Node):
    """A ``luna-node`` agent connected over an authenticated link."""

    link: Link[NodeMessage, SupervisorOrder]
    workers: dict[str, RemoteWorker]
    _spawns: dict[str, asyncio.Future[int]]
    _keys: itertools.count[int]
    _alive: bool

    def __init__(self, name: str, capacity: int, link: Link[NodeMessage, SupervisorOrder]) -> None:
        super().__init__(name, capacity)
        self.link = link
        self.workers = {}
        self._spawns = {}
        self._keys = itertools.count(1)
        self._alive = True

    @property
    @override
    def alive(self) -> bool:
        return self._alive and not self.link.closing

    @override
    async def spawn(self, spec: ClusterSpec, generation: int, env: Mapping[str, str]) -> Worker:
        key = f"c{spec.cluster_id}-g{generation}-{next(self._keys)}"
        started: asyncio.Future[int] = asyncio.get_running_loop().create_future()
        self._spawns[key] = started
        worker = RemoteWorker(spec, generation, self.name, key=key, remote=self)
        self.workers[key] = worker
        try:
            self.link.send(Spawn(key, dict(env)))
            worker.remote_pid = await asyncio.wait_for(started, 60)
        except (LinkError, TimeoutError, WorkerError) as error:
            _ = self.workers.pop(key, None)
            raise WorkerError(f"node {self.name} could not start cluster {spec.cluster_id}: {error}") from error
        finally:
            _ = self._spawns.pop(key, None)
        return worker

    async def serve(self) -> None:
        """Handles the node's messages until its link drops or goes quiet, then marks its workers lost."""
        heartbeat = asyncio.create_task(self._heartbeat())
        try:
            await self._receive_messages()
        finally:
            _ = heartbeat.cancel()
            self._alive = False
            await self.link.close()
            for started in self._spawns.values():
                if not started.done():
                    started.set_exception(WorkerError("the node disconnected"))
            for worker in self.workers.values():
                worker.finish(-1, lost=True)

    async def _receive_messages(self) -> None:
        while True:
            try:
                message = await self.link.recv(_LINK_TIMEOUT)
            except TimeoutError:
                _log.error("node %s stopped answering", self.name)
                return
            except LinkError as error:
                _log.error("node %s: %s", self.name, error)
                return

            if message is None:
                return
            self._handle_message(message)

    def _deliver_output(self, key: str, line: msgspec.Raw) -> None:
        worker = self.workers.get(key)
        if worker is None:
            return
        try:
            worker.deliver(decode_worker(bytes(line)))
        except msgspec.DecodeError:
            _log.warning("cluster %d on %s wrote a malformed protocol line", worker.spec.cluster_id, self.name)

    def _spawn_result(self, key: str, outcome: int | WorkerError) -> None:
        started = self._spawns.get(key)
        if started is None or started.done():
            return

        if isinstance(outcome, WorkerError):
            started.set_exception(outcome)
        else:
            started.set_result(outcome)

    def _handle_message(self, message: NodeMessage) -> None:
        match message:
            case WorkerOutput(key=key, line=line):
                self._deliver_output(key, line)
            case Spawned(key=key, pid=pid):
                self._spawn_result(key, pid)
            case SpawnFailed(key=key, error=error):
                self._spawn_result(key, WorkerError(error))
            case WorkerExited(key=key, code=code):
                worker = self.workers.pop(key, None)
                if worker is not None:
                    worker.finish(code)
            case Pong() | NodeHello():
                pass

    async def _heartbeat(self) -> None:
        while True:
            await asyncio.sleep(_HEARTBEAT)
            try:
                self.link.send(Ping())
                async with asyncio.timeout(_LINK_TIMEOUT):
                    await self.link.drain()
            except (LinkError, ConnectionError, TimeoutError):
                await self.link.close()
                return


@dataclass(frozen=True, slots=True)
class WorkerHealth:
    cluster_id: int
    generation: int
    node: str
    pid: int | None
    phase: WorkerPhase | Literal["lost"]
    shard_ids: tuple[int, ...]
    ready_shards: tuple[int, ...]
    mesh: str | None
    restarts: int
    """Times :meth:`Supervisor.watch` has restarted this cluster."""
    last_exit: int | None
    """Exit code of the worker that last crashed here."""
    restart_in: float | None
    """Seconds until the next restart attempt, while the cluster is down."""


@dataclass(frozen=True, slots=True)
class NodeHealth:
    name: str
    capacity: int
    alive: bool
    clusters: int


@dataclass(frozen=True, slots=True)
class Health:
    ready: bool
    """Every cluster's shards reached READY or RESUMED and the supervisor is not stopping."""
    busy: bool
    """A start, rolling restart, reshard or crash restart is in progress."""
    stopping: bool
    shard_count: int
    nodes: tuple[NodeHealth, ...]
    workers: tuple[WorkerHealth, ...]
    resharding: tuple[WorkerHealth, ...] = ()
    """The generation a reshard in progress is bringing up, before it takes over."""


@dataclass(slots=True, eq=False)
class _Restarts:
    count: int = 0
    failures: int = 0
    """Consecutive crashes; back to one once a worker stays up for ``max_restart_delay``."""
    due: float = 0.0
    seen: Worker | None = None
    """The dead worker ``due`` was computed for, so each crash is counted once."""
    last_exit: int | None = None


class Supervisor:
    command: tuple[str, ...]
    clusters: int
    shard_count: int
    max_concurrency: int
    env: dict[str, str]
    boot_timeout: float
    ready_timeout: float
    handoff_timeout: float
    drain_timeout: float
    restart_delay: float
    max_restart_delay: float
    node_grace: float
    handoff_dir: Path
    workers: dict[int, Worker]
    nodes: dict[str, Node]
    _fresh: dict[int, Worker]
    _live: list[Worker]
    _restarts: dict[int, _Restarts]
    _secret: bytes | None
    _server: asyncio.Server | None
    _node_tasks: set[asyncio.Task[None]]
    _capacity_changed: asyncio.Event
    _generation: int
    _commands: int
    _lock: asyncio.Lock
    _stopping: bool

    def __init__(
        self,
        command: Sequence[str],
        *,
        clusters: int,
        shard_count: int,
        max_concurrency: int = 1,
        env: Mapping[str, str] | None = None,
        boot_timeout: float = 120.0,
        ready_timeout: float = 600.0,
        handoff_dir: Path | None = None,
        secret: bytes | None = None,
        local_capacity: int | None = None,
        mesh: MeshSettings | None = None,
        node_grace: float = 15.0,
        handoff_timeout: float = 600.0,
        drain_timeout: float = 60.0,
        restart_delay: float = 1.0,
        max_restart_delay: float = 60.0,
    ) -> None:
        """``secret`` is required to accept remote nodes (:meth:`listen`) and keys the mesh; the
        ``secret`` in ``mesh`` is replaced by one derived from it. ``local_capacity`` caps the
        clusters run on this host: ``0`` only coordinates, ``None`` means as many as needed.

        ``handoff_timeout`` bounds how long an old worker may take to freeze before it is
        killed; ``drain_timeout`` how long :meth:`stop` waits for workers to exit. A crashed
        worker restarts after ``restart_delay`` seconds, doubling per consecutive crash up to
        ``max_restart_delay``."""
        if secret is not None and len(secret) < MIN_SECRET:
            raise ValueError(f"the cluster secret must be at least {MIN_SECRET} bytes")
        self.command = tuple(command)
        self.clusters = clusters
        self.shard_count = shard_count
        self.max_concurrency = max_concurrency
        self.env = dict(env if env is not None else os.environ)
        self.boot_timeout = boot_timeout
        self.ready_timeout = ready_timeout
        self.handoff_timeout = handoff_timeout
        self.drain_timeout = drain_timeout
        self.restart_delay = restart_delay
        self.max_restart_delay = max_restart_delay
        self.node_grace = node_grace
        # Handoff snapshots contain session ids and cached user data: keep them private.
        self.handoff_dir = handoff_dir or Path(tempfile.mkdtemp(prefix="luna-handoff-"))
        self.handoff_dir.mkdir(mode=0o700, parents=True, exist_ok=True)
        self.workers = {}
        self.nodes = {}
        self._fresh = {}
        self._live = []
        self._restarts = {}
        self._secret = secret
        self._server = None
        self._node_tasks = set()
        self._capacity_changed = asyncio.Event()
        self._generation = 0
        self._commands = 0
        self._lock = asyncio.Lock()
        self._stopping = False

        mesh_key = mesh_secret(secret) if secret is not None else secrets.token_bytes(32)
        local_mesh = replace(mesh or MeshSettings(secret=mesh_key), secret=mesh_key)
        if local_capacity != 0:
            capacity = local_capacity if local_capacity is not None else 1 << 30
            self.nodes[LOCAL] = LocalNode(self.command, self.env, local_mesh, capacity)

    def plan(self, shard_count: int | None = None, clusters: int | None = None) -> list[ClusterSpec]:
        shard_count = shard_count or self.shard_count
        layout = plan_clusters(shard_count, clusters or self.clusters, self.max_concurrency)
        return [ClusterSpec(cluster_id, tuple(shard_ids), shard_count) for cluster_id, shard_ids in enumerate(layout)]

    async def listen(self, host: str, port: int, *, ssl: _ssl.SSLContext | None = None) -> tuple[str, int]:
        """Accepts ``luna-node`` agents on ``host:port``. Returns the bound address."""
        if self._secret is None:
            raise ValueError("accepting remote nodes needs a cluster secret")
        self._server = await asyncio.start_server(self._accept_node, host, port, ssl=ssl, limit=LINK_LIMIT)
        bound: tuple[str, int] = self._server.sockets[0].getsockname()[:2]  # pyright: ignore[reportAny]
        _log.info("accepting nodes on %s:%d%s", bound[0], bound[1], " over TLS" if ssl else "")
        return bound

    async def _accept_node(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        task = asyncio.current_task()
        if task is not None:
            self._node_tasks.add(task)
            task.add_done_callback(self._node_tasks.discard)

        assert self._secret is not None
        try:
            link = await accept_link(reader, writer, self._secret)
            hello = await link.recv(10)
        except (LinkError, TimeoutError, ConnectionError) as error:
            _log.warning("rejected a node connection: %s", error)
            writer.close()
            return

        if not isinstance(hello, NodeHello) or hello.capacity < 0:
            _log.warning("node at %s did not introduce itself", link.peer)
            await link.close()
            return

        current = self.nodes.get(hello.name)
        if current is not None and current.alive:
            _log.warning("refused a second node named %r from %s", hello.name, link.peer)
            with contextlib.suppress(LinkError):
                link.send(Refused(f"a node named {hello.name!r} is already connected"))
            await link.close()
            return

        node = RemoteNode(hello.name, hello.capacity, link)
        self.nodes[hello.name] = node
        self._capacity_changed.set()
        _log.info("node %s joined from %s with capacity %d", hello.name, link.peer, hello.capacity)
        try:
            await node.serve()
        finally:
            if self.nodes.get(hello.name) is node:
                del self.nodes[hello.name]
            lost = sorted(worker.spec.cluster_id for worker in node.workers.values())
            if not self._stopping:
                _log.error("node %s left; clusters %s will restart elsewhere", hello.name, lost or "none")

    def capacity(self) -> int:
        return sum(node.capacity for node in self.nodes.values() if node.alive)

    async def wait_for_capacity(self, clusters: int | None = None) -> None:
        """Waits until the connected nodes can hold ``clusters`` (default: all) workers."""
        wanted = clusters or self.clusters
        while self.capacity() < wanted:
            _log.info("waiting for nodes: capacity %d of %d", self.capacity(), wanted)
            self._capacity_changed.clear()
            with contextlib.suppress(TimeoutError):
                async with asyncio.timeout(30):
                    _ = await self._capacity_changed.wait()

    def _load(self) -> Counter[str]:
        return Counter(worker.node for worker in itertools.chain(self.workers.values(), self._fresh.values()))

    def _place(self, prefer: str | None = None) -> Node:
        if prefer is not None and (node := self.nodes.get(prefer)) is not None and node.alive:
            return node

        alive = [node for node in self.nodes.values() if node.alive and node.capacity > 0]
        if not alive:
            raise WorkerError("no node is available to run a cluster")

        load = self._load()
        return min(alive, key=lambda node: (load[node.name] / node.capacity, -node.capacity, node.name))

    def _env(self, spec: ClusterSpec, generation: int, node: Node, peers: int | None) -> dict[str, str]:
        return {
            "LUNA_SUPERVISED": "1",
            "LUNA_CLUSTER_ID": str(spec.cluster_id),
            "LUNA_SHARD_IDS": ",".join(map(str, spec.shard_ids)),
            "LUNA_SHARD_COUNT": str(spec.shard_count),
            # The global REST limit is per token, so it is split across every host. A rolling
            # restart runs at most one extra worker beside the rest; a reshard passes its own count.
            "LUNA_CLUSTER_COUNT": str(peers or self.clusters + 1),
            # The invalid-request ban is per IP, so it is split across this host only.
            "LUNA_HOST_CLUSTER_COUNT": str(2 * max(1, min(node.capacity, self.clusters))),
            "LUNA_GENERATION": str(generation),
        }

    async def _spawn(
        self, spec: ClusterSpec, generation: int, peers: int | None = None, prefer: str | None = None
    ) -> Worker:
        if self._stopping:
            raise WorkerError("the supervisor is stopping")

        node = self._place(prefer)
        worker = await node.spawn(spec, generation, self._env(spec, generation, node, peers))
        self._live = [*self._alive(), worker]
        if self._stopping:
            # stop() began while this worker was being started, so it was not told to stop.
            with contextlib.suppress(WorkerError):
                worker.send(Shutdown())
            raise WorkerError("the supervisor is stopping")

        _log.info("cluster %d gen %d started on %s as pid %s", spec.cluster_id, generation, node.name, worker.pid)
        return worker

    def _alive(self) -> list[Worker]:
        return [worker for worker in self._live if worker.returncode is None]

    async def _boot(
        self, spec: ClusterSpec, generation: int, peers: int | None = None, prefer: str | None = None
    ) -> Worker:
        worker = await self._spawn(spec, generation, peers, prefer)
        try:
            _ = await worker.expect(Booted, self.boot_timeout)
        except (WorkerError, TimeoutError):
            worker.kill()
            raise
        return worker

    def _publish_peers(self, workers: Mapping[int, Worker]) -> None:
        """Sends ``workers`` their own peer table. Generations never share a table, so a
        resharding generation cannot route to the one it replaces."""
        if not workers:
            return

        shard_count = next(iter(workers.values())).spec.shard_count
        table = Peers(
            shard_count,
            [
                Peer(cluster_id, worker.mesh, list(worker.spec.shard_ids))
                for cluster_id, worker in sorted(workers.items())
                if worker.mesh is not None and worker.returncode is None
            ],
        )
        for worker in workers.values():
            with contextlib.suppress(WorkerError):
                worker.send(table)

    async def start(self) -> None:
        """Brings every cluster up, one identify window apart. A cluster that crashes or hangs
        on the way is killed and left to :meth:`watch`, which restarts it with backoff; this
        raises :class:`WorkerError` only if no cluster came up at all."""
        await self.wait_for_capacity()
        async with self._lock:
            self._generation += 1
            started_count = 0
            for spec in self.plan():
                if await self._start_cluster(spec):
                    started_count += 1
                await asyncio.sleep(_IDENTIFY_GAP)

            if started_count == 0:
                raise WorkerError("no cluster started")

    async def _start_cluster(self, spec: ClusterSpec) -> bool:
        worker = await self._spawn(spec, self._generation)
        self.workers[spec.cluster_id] = worker
        try:
            _ = await worker.expect(Booted, self.boot_timeout)
            self._publish_peers(self.workers)
            worker.send_start(Start())
            _ = await worker.expect(Started, self.boot_timeout)
            _ = await worker.expect(Ready, self.ready_timeout)
        except (WorkerError, TimeoutError) as error:
            worker.kill()
            if self._stopping:
                raise
            _log.error("cluster %d failed to start (%s); it will be restarted", spec.cluster_id, _why(error))
            return False
        return True

    async def rolling_restart(self) -> bool:
        """Replaces every worker with one running the current code, one cluster at a time.

        Returns ``False`` if it stopped early because a new worker failed. Clusters not yet
        reached keep the old code; one whose new worker died after taking over is restarted by
        :meth:`watch`. If an old worker crashes or hangs while handing over, it is killed and
        the new one starts fresh instead of resuming."""
        async with self._lock:
            self._generation += 1
            for cluster_id, old in sorted(self.workers.items()):
                if not await self._replace(cluster_id, old):
                    return False
            return True

    async def _replace(self, cluster_id: int, old: Worker) -> bool:
        # A shard must never run in two workers at once: the new worker boots without connecting,
        # and is told to start only once the old one has frozen its shards or is gone.
        try:
            new = await self._boot(old.spec, self._generation, prefer=old.node)
        except (WorkerError, TimeoutError) as error:
            _log.error("cluster %d: new code failed to boot (%s); keeping the old worker", cluster_id, _why(error))
            return False

        start: Start | None = None
        snapshot = self.handoff_dir / f"cluster-{cluster_id}-gen-{self._generation}.snap"
        if new.node == old.node and old.returncode is None:
            start = await self._freeze(cluster_id, old, snapshot)
        if start is None:
            # Nothing was frozen, so the old worker may still be running these shards.
            await self._retire(old)
            # Once it is gone, so a half-written snapshot is not still open. Remote nodes
            # keep theirs in their own handoff directory.
            with contextlib.suppress(OSError):
                await asyncio.to_thread(snapshot.unlink, missing_ok=True)
            start = Start()

        self.workers[cluster_id] = new
        try:
            new.send_start(start)
            self._publish_peers(self.workers)
            _ = await new.expect(Started, self.boot_timeout)
            await old.wait(30)
            _ = await new.expect(Ready, self.ready_timeout)
        except (WorkerError, TimeoutError) as error:
            _log.error(
                "cluster %d: new worker failed after taking over (%s); it will be restarted", cluster_id, _why(error)
            )
            new.kill()
            await old.wait(30)
            return False

        _log.info("cluster %d now on generation %d", cluster_id, self._generation)
        return True

    async def _freeze(self, cluster_id: int, old: Worker, snapshot: Path) -> Start | None:
        """Has ``old`` freeze its shards and write the handoff snapshot. Returns what the new
        worker starts with, or ``None`` if ``old`` died or hung first (it is then killed)."""
        try:
            old.send(Freeze(snapshot=str(snapshot)))
            frozen = await old.expect(Frozen, self.handoff_timeout)
        except (WorkerError, TimeoutError) as error:
            _log.error(
                "cluster %d: old worker failed to hand over (%s); the new one starts fresh", cluster_id, _why(error)
            )
            old.kill()
            return None
        return Start(sessions=frozen.sessions, snapshot=str(snapshot))

    async def _retire(self, worker: Worker) -> None:
        """Returns once ``worker`` can no longer be running its shards: it exited or was killed,
        or its node has been unreachable for ``node_grace`` seconds and so has stopped it."""
        await worker.wait(10)
        if worker.lost_at is not None:
            await asyncio.sleep(max(0.0, worker.lost_at + self.node_grace - time.monotonic()))

    async def reshard(self, shard_count: int, clusters: int | None = None) -> bool:
        """Moves to a new shard count without a gap in service. Returns ``False`` if the new
        generation failed to come up, in which case the current one keeps serving unchanged."""
        async with self._lock:
            self._generation += 1
            self._fresh = {}
            specs = self.plan(shard_count, clusters)
            try:
                await self._start_fresh(specs)
            except (WorkerError, TimeoutError) as error:
                _log.error("reshard aborted (%s); the current generation keeps serving", _why(error))
                await self._discard_fresh()
                return False

            dead = sorted(cluster_id for cluster_id, worker in self._fresh.items() if worker.returncode is not None)
            if dead:
                _log.error("reshard aborted: new clusters %s exited; the current generation keeps serving", dead)
                await self._discard_fresh()
                return False

            fresh = self._fresh
            self._fresh = {}
            await self._switch_over(fresh)

            self.workers = fresh
            self._restarts.clear()
            self.shard_count = shard_count
            self.clusters = len(fresh)
            return True

    async def _start_fresh(self, specs: Sequence[ClusterSpec]) -> None:
        peers = max(len(self.workers), self.clusters) + len(specs)
        for spec in specs:
            worker = await self._boot(spec, self._generation, peers)
            self._fresh[spec.cluster_id] = worker
            self._publish_peers(self._fresh)
            worker.send_start(Start(dispatch=False))
            _ = await worker.expect(Started, self.boot_timeout)
            _ = await worker.expect(Ready, self.ready_timeout)
            await asyncio.sleep(_IDENTIFY_GAP)

    async def _switch_over(self, fresh: Mapping[int, Worker]) -> None:
        """Moves event delivery to ``fresh``, then shuts the current generation down."""
        # Old workers confirm they stopped before new ones start, so no event is handled
        # by both generations. Workers too old to confirm are not waited for.
        await self._set_dispatch(self.workers.values(), enabled=False)
        await self._set_dispatch(fresh.values(), enabled=True)

        for old in self.workers.values():
            with contextlib.suppress(WorkerError):
                old.send(Shutdown())
        for old in self.workers.values():
            with contextlib.suppress(WorkerError, TimeoutError):
                _ = await old.expect(Stopped, 60)
            await old.wait(30)

    async def _discard_fresh(self) -> None:
        for worker in self._fresh.values():
            with contextlib.suppress(WorkerError):
                worker.send(Shutdown())
        _ = await asyncio.gather(*(worker.wait(30) for worker in self._fresh.values()))
        self._fresh = {}

    @staticmethod
    async def _set_dispatch(workers: Iterable[Worker], *, enabled: bool) -> None:
        confirming: list[Worker] = []
        for worker in workers:
            can_confirm = DISPATCH_ACK in worker.features
            try:
                worker.send(SetDispatch(enabled=enabled, ack=can_confirm))
            except WorkerError:
                continue
            if can_confirm:
                confirming.append(worker)

        async def await_confirmation(worker: Worker) -> None:
            try:
                while (await worker.expect(DispatchSet, 5)).enabled != enabled:
                    pass
            except (WorkerError, TimeoutError) as error:
                _log.warning("cluster %d did not confirm dispatch=%s: %s", worker.spec.cluster_id, enabled, _why(error))

        _ = await asyncio.gather(*(await_confirmation(worker) for worker in confirming))

    async def forward(
        self, name: str, args: Sequence[str] = (), *, cluster: int | None = None, within: float = 60.0
    ) -> dict[int, Reply]:
        """Sends an operator command to ``Bot.on_supervisor_command`` in every worker, or only in
        ``cluster``, and returns each cluster's reply. A worker that exits or misses ``within``
        seconds gets a failed reply."""
        async with self._lock:
            self._commands += 1
            command = Command(self._commands, name, list(args))
            workers = sorted(
                (cluster_id, worker) for cluster_id, worker in self.workers.items() if cluster in {None, cluster_id}
            )
            replies = await asyncio.gather(*(self._ask(worker, command, within) for _, worker in workers))
            return {cluster_id: reply for (cluster_id, _), reply in zip(workers, replies, strict=True)}

    @staticmethod
    async def _ask(worker: Worker, command: Command, within: float) -> Reply:
        try:
            worker.send(command)
            async with asyncio.timeout(within):
                # A reply to an earlier command that timed out can still be queued; skip it.
                while (reply := await worker.expect(Reply, within)).id != command.id:
                    pass
        except WorkerError as error:
            return Reply(command.id, ok=False, text=str(error))
        except TimeoutError:
            return Reply(command.id, ok=False, text=f"no reply within {within:g}s")
        return reply

    async def stop(self) -> None:
        """Drains every worker: each closes its shards, writes its snapshot if it has one
        configured, and exits. Workers still running after ``drain_timeout`` are killed.
        An operation in progress (start, restart, reshard) is abandoned, since its workers
        are told to stop too."""
        self._stopping = True
        for worker in self._alive():
            with contextlib.suppress(WorkerError):
                worker.send(Shutdown())

        async with self._lock:
            _ = await asyncio.gather(*(worker.wait(self.drain_timeout) for worker in self._alive()))
            self.workers.clear()
            self._live.clear()

        if self._server is not None:
            self._server.close()
        for node in list(self.nodes.values()):
            if isinstance(node, RemoteNode):
                await node.link.close()
        for task in list(self._node_tasks):
            _ = task.cancel()

    def health(self) -> Health:
        workers = [
            self._worker_health(cluster_id, worker, track=True) for cluster_id, worker in sorted(self.workers.items())
        ]
        resharding = [
            self._worker_health(cluster_id, worker, track=False) for cluster_id, worker in sorted(self._fresh.items())
        ]
        load = self._load()

        return Health(
            ready=bool(workers) and not self._stopping and all(worker.phase == "ready" for worker in workers),
            busy=self._lock.locked(),
            stopping=self._stopping,
            shard_count=self.shard_count,
            nodes=tuple(
                NodeHealth(name, node.capacity, node.alive, load[name]) for name, node in sorted(self.nodes.items())
            ),
            workers=tuple(workers),
            resharding=tuple(resharding),
        )

    def _worker_health(self, cluster_id: int, worker: Worker, *, track: bool) -> WorkerHealth:
        """``track`` is for serving workers, whose crashes count toward restarts."""
        down = worker.returncode is not None
        restarts = _Restarts()
        if track:
            restarts = self._note_exit(cluster_id, worker) if down else self._restarts.get(cluster_id, restarts)

        return WorkerHealth(
            cluster_id=cluster_id,
            generation=worker.generation,
            node=worker.node,
            pid=worker.pid,
            phase="lost" if worker.lost_at is not None else worker.phase,
            shard_ids=worker.spec.shard_ids,
            ready_shards=worker.ready_shards,
            mesh=worker.mesh,
            restarts=restarts.count,
            last_exit=worker.returncode if down else restarts.last_exit,
            restart_in=max(0.0, restarts.due - time.monotonic()) if down and restarts.seen is worker else None,
        )

    def status(self) -> list[str]:
        health = self.health()
        flags = [name for name, is_set in (("stopping", health.stopping), ("busy", health.busy)) if is_set]
        lines = [", ".join(["ready" if health.ready else "not ready", *flags])]
        lines.extend(
            f"node {node.name}: capacity {node.capacity}, {'up' if node.alive else 'down'}, {node.clusters} clusters"
            for node in health.nodes
        )

        for worker in health.workers:
            line = (
                f"cluster {worker.cluster_id} gen {worker.generation} on {worker.node} pid {worker.pid}"
                f" mesh {worker.mesh} shards {list(worker.shard_ids)} {worker.phase}"
                f" ({len(worker.ready_shards)}/{len(worker.shard_ids)} ready)"
            )
            if worker.restarts:
                line += f", restarted {worker.restarts}x, last exit {worker.last_exit}"
            if worker.restart_in is not None:
                line += f", restarting in {worker.restart_in:.1f}s"
            lines.append(line)

        return lines

    def _delay(self, failures: int) -> float:
        return min(self.max_restart_delay, self.restart_delay * 2.0 ** max(0, failures - 1))

    def _note_exit(self, cluster_id: int, worker: Worker) -> _Restarts:
        """Counts ``worker``'s exit once and schedules its restart."""
        restarts = self._restarts.setdefault(cluster_id, _Restarts())
        if restarts.seen is worker:
            return restarts

        exited_at = worker.exited_at or time.monotonic()
        was_stable = exited_at - worker.spawned_at >= self.max_restart_delay
        restarts.seen = worker
        restarts.last_exit = worker.returncode
        restarts.failures = 1 if was_stable else restarts.failures + 1
        restarts.due = exited_at + self._delay(restarts.failures)
        if worker.lost_at is not None:
            restarts.due = max(restarts.due, worker.lost_at + self.node_grace)

        return restarts

    async def watch(self) -> None:
        """Restarts workers that exit on their own (crashes) or whose node is lost, and kills
        ones stuck short of READY for longer than ``ready_timeout`` so they restart too.

        A crashed worker restarts on the same node once its backoff delay has passed; one on
        a lost node waits ``node_grace`` seconds and then goes to the least loaded node left.
        Either way it identifies fresh, or resumes the sessions it saved to Redis."""
        while not self._stopping:
            await asyncio.sleep(_WATCH_EVERY)
            if self._lock.locked():
                continue
            for cluster_id, worker in list(self.workers.items()):
                if self._stopping:
                    return
                if worker.returncode is None:
                    self._kill_if_stuck(cluster_id, worker)
                elif time.monotonic() >= self._note_exit(cluster_id, worker).due:
                    await self._restart(cluster_id, worker)

    def _kill_if_stuck(self, cluster_id: int, worker: Worker) -> None:
        if worker.phase not in {"starting", "connecting"} or worker.start_sent_at is None:
            return
        if time.monotonic() - worker.start_sent_at > self.ready_timeout:
            _log.error("cluster %d not ready after %gs; killing it", cluster_id, self.ready_timeout)
            worker.kill()

    async def _restart(self, cluster_id: int, dead: Worker) -> None:
        async with self._lock:
            # stop(), a reshard or a rolling restart may have replaced it while this waited.
            if self._stopping or self.workers.get(cluster_id) is not dead:
                return

            restarts = self._restarts[cluster_id]
            restarts.count += 1
            _log.error("cluster %d exited with %s; restarting", cluster_id, dead.returncode)
            prefer = dead.node if dead.lost_at is None else None
            try:
                new = await self._boot(dead.spec, dead.generation, prefer=prefer)
            except (WorkerError, TimeoutError) as error:
                restarts.failures += 1
                delay = self._delay(restarts.failures)
                restarts.due = time.monotonic() + delay
                _log.error("cluster %d failed to restart (%s); trying again in %.1fs", cluster_id, _why(error), delay)
                return

            self.workers[cluster_id] = new
            self._publish_peers(self.workers)
            try:
                new.send_start(Start())
                _ = await new.expect(Started, self.boot_timeout)
            except (WorkerError, TimeoutError) as error:
                _log.error("cluster %d failed to restart: %s", cluster_id, _why(error))
                new.kill()
                return
            await asyncio.sleep(_IDENTIFY_GAP)
