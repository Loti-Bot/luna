"""Runs a bot as several worker processes and replaces them without downtime.

Rolling restart (new code, same shards): for each cluster a new worker boots with the new
code, the old worker freezes its shards without ending the sessions and writes its cache to a
handoff snapshot, and the new worker loads that snapshot and resumes the same sessions. Discord
replays every event after the frozen sequence numbers, so nothing is lost or handled twice.
If the new code fails to boot, the old worker is never frozen and keeps serving.

Resharding (different shard count): sessions cannot carry over, so a full new generation
identifies with dispatch turned off and fills its cache while the old one keeps serving. Once
every new shard is ready, delivery switches over: old workers stop dispatching, new ones start,
and the old generation shuts down. Events arriving in the few milliseconds between those two
switches are dropped by both generations; nothing is handled twice.
"""

from __future__ import annotations

import asyncio
import contextlib
import logging
import os
import tempfile
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from pathlib import Path

import msgspec

from luna._native import plan_clusters
from luna.cluster.protocol import (
    Booted,
    Command,
    Freeze,
    Frozen,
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
)

__all__ = ("ClusterSpec", "Supervisor", "WorkerProcess")

_log = logging.getLogger("luna.cluster")
# Identify buckets are shared across processes; a new cluster waits out the 5 second window.
_IDENTIFY_GAP = 5.5


class WorkerError(RuntimeError):
    pass


@dataclass(frozen=True, slots=True)
class ClusterSpec:
    cluster_id: int
    shard_ids: tuple[int, ...]
    shard_count: int


@dataclass(slots=True)
class WorkerProcess:
    spec: ClusterSpec
    generation: int
    process: asyncio.subprocess.Process
    inbox: asyncio.Queue[WorkerMessage | None] = field(default_factory=asyncio.Queue[WorkerMessage | None])
    reader: asyncio.Task[None] | None = None

    def send(self, message: SupervisorMessage) -> None:
        stdin = self.process.stdin
        if stdin is None or stdin.is_closing():
            msg = f"cluster {self.spec.cluster_id} is not accepting messages"
            raise WorkerError(msg)
        stdin.write(encode(message))

    async def expect[M: WorkerMessage](self, kind: type[M], within: float) -> M:
        async with asyncio.timeout(within):
            while True:
                message = await self.inbox.get()
                if message is None:
                    msg = f"cluster {self.spec.cluster_id} exited while waiting for {kind.__name__}"
                    raise WorkerError(msg)
                if isinstance(message, kind):
                    return message

    async def read_loop(self) -> None:
        stdout = self.process.stdout
        if stdout is None:
            return
        while line := await stdout.readline():
            try:
                self.inbox.put_nowait(decode_worker(line))
            except msgspec.DecodeError:
                _log.warning("cluster %d wrote a malformed protocol line", self.spec.cluster_id)
        self.inbox.put_nowait(None)

    async def wait(self, within: float) -> None:
        try:
            async with asyncio.timeout(within):
                _ = await self.process.wait()
        except TimeoutError:
            self.process.kill()
            _ = await self.process.wait()


class Supervisor:
    command: tuple[str, ...]
    clusters: int
    shard_count: int
    max_concurrency: int
    env: dict[str, str]
    boot_timeout: float
    ready_timeout: float
    handoff_dir: Path
    workers: dict[int, WorkerProcess]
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
    ) -> None:
        self.command = tuple(command)
        self.clusters = clusters
        self.shard_count = shard_count
        self.max_concurrency = max_concurrency
        self.env = dict(env if env is not None else os.environ)
        self.boot_timeout = boot_timeout
        self.ready_timeout = ready_timeout
        # Handoff snapshots contain session ids and cached user data: keep them private.
        self.handoff_dir = handoff_dir or Path(tempfile.mkdtemp(prefix="luna-handoff-"))
        self.handoff_dir.mkdir(mode=0o700, parents=True, exist_ok=True)
        self.workers = {}
        self._generation = 0
        self._commands = 0
        self._lock = asyncio.Lock()
        self._stopping = False

    def plan(self, shard_count: int | None = None, clusters: int | None = None) -> list[ClusterSpec]:
        count = shard_count or self.shard_count
        layout = plan_clusters(count, clusters or self.clusters, self.max_concurrency)
        return [ClusterSpec(i, tuple(ids), count) for i, ids in enumerate(layout)]

    async def _spawn(self, spec: ClusterSpec, generation: int, peers: int | None = None) -> WorkerProcess:
        env = {
            **self.env,
            "LUNA_SUPERVISED": "1",
            "LUNA_CLUSTER_ID": str(spec.cluster_id),
            "LUNA_SHARD_IDS": ",".join(map(str, spec.shard_ids)),
            "LUNA_SHARD_COUNT": str(spec.shard_count),
            # Both generations run side by side during a handoff, so budget for twice as many.
            "LUNA_CLUSTER_COUNT": str(peers or self.clusters * 2),
            "LUNA_GENERATION": str(generation),
        }
        process = await asyncio.create_subprocess_exec(
            *self.command,
            stdin=asyncio.subprocess.PIPE,
            stdout=asyncio.subprocess.PIPE,
            stderr=None,
            env=env,
        )
        worker = WorkerProcess(spec, generation, process)
        worker.reader = asyncio.create_task(worker.read_loop(), name=f"luna-cluster-{spec.cluster_id}-reader")
        _log.info("cluster %d gen %d started as pid %d", spec.cluster_id, generation, process.pid)
        return worker

    async def _boot(self, spec: ClusterSpec, generation: int, peers: int | None = None) -> WorkerProcess:
        worker = await self._spawn(spec, generation, peers)
        try:
            _ = await worker.expect(Booted, self.boot_timeout)
        except (WorkerError, TimeoutError):
            worker.process.kill()
            raise
        return worker

    async def start(self) -> None:
        async with self._lock:
            self._generation += 1
            for spec in self.plan():
                worker = await self._boot(spec, self._generation)
                worker.send(Start())
                _ = await worker.expect(Started, self.boot_timeout)
                _ = await worker.expect(Ready, self.ready_timeout)
                self.workers[spec.cluster_id] = worker
                await asyncio.sleep(_IDENTIFY_GAP)

    async def rolling_restart(self) -> None:
        """Replaces every worker with one running the current code, one cluster at a time."""
        async with self._lock:
            self._generation += 1
            for cluster_id, old in sorted(self.workers.items()):
                try:
                    new = await self._boot(old.spec, self._generation)
                except (WorkerError, TimeoutError) as e:
                    _log.error("cluster %d: new code failed to boot (%s); keeping the old worker", cluster_id, e)
                    return
                snapshot = self.handoff_dir / f"cluster-{cluster_id}-gen-{self._generation}.snap"
                old.send(Freeze(snapshot=str(snapshot)))
                frozen = await old.expect(Frozen, self.ready_timeout)
                new.send(Start(sessions=frozen.sessions, snapshot=str(snapshot)))
                _ = await new.expect(Started, self.boot_timeout)
                self.workers[cluster_id] = new
                await old.wait(30)
                _ = await new.expect(Ready, self.ready_timeout)
                _log.info("cluster %d now on generation %d", cluster_id, self._generation)

    async def reshard(self, shard_count: int, clusters: int | None = None) -> bool:
        """Moves to a new shard count without a gap in service. Returns ``False`` if the new
        generation failed to come up, in which case the current one keeps serving unchanged."""
        async with self._lock:
            self._generation += 1
            fresh: dict[int, WorkerProcess] = {}
            specs = self.plan(shard_count, clusters)
            peers = max(len(self.workers), self.clusters) + len(specs)
            try:
                for spec in specs:
                    worker = await self._boot(spec, self._generation, peers)
                    worker.send(Start(dispatch=False))
                    _ = await worker.expect(Started, self.boot_timeout)
                    _ = await worker.expect(Ready, self.ready_timeout)
                    fresh[spec.cluster_id] = worker
                    await asyncio.sleep(_IDENTIFY_GAP)
            except (WorkerError, TimeoutError) as e:
                _log.error("reshard aborted (%s); the current generation keeps serving", e)
                for worker in fresh.values():
                    with contextlib.suppress(WorkerError):
                        worker.send(Shutdown())
                    await worker.wait(30)
                return False
            for old in self.workers.values():
                old.send(SetDispatch(enabled=False))
            for new in fresh.values():
                new.send(SetDispatch(enabled=True))
            for old in self.workers.values():
                old.send(Shutdown())
            for old in self.workers.values():
                with contextlib.suppress(WorkerError, TimeoutError):
                    _ = await old.expect(Stopped, 60)
                await old.wait(30)
            self.workers = fresh
            self.shard_count = shard_count
            self.clusters = len(fresh)
            return True

    async def forward(
        self, name: str, args: Sequence[str] = (), *, cluster: int | None = None, within: float = 60.0
    ) -> dict[int, Reply]:
        """Sends an operator command to ``Bot.on_supervisor_command`` in every worker, or only in
        ``cluster``, and returns each cluster's reply. A worker that exits or misses ``within``
        seconds gets a failed reply."""
        async with self._lock:
            self._commands += 1
            command = Command(self._commands, name, list(args))
            workers = sorted(item for item in self.workers.items() if cluster in {None, item[0]})
            replies = await asyncio.gather(*(self._ask(worker, command, within) for _, worker in workers))
            return {cluster_id: reply for (cluster_id, _), reply in zip(workers, replies, strict=True)}

    @staticmethod
    async def _ask(worker: WorkerProcess, command: Command, within: float) -> Reply:
        try:
            worker.send(command)
            async with asyncio.timeout(within):
                # A reply to an earlier command that timed out can still be queued; skip it.
                while (reply := await worker.expect(Reply, within)).id != command.id:
                    pass
        except WorkerError as e:
            return Reply(command.id, ok=False, text=str(e))
        except TimeoutError:
            return Reply(command.id, ok=False, text=f"no reply within {within:g}s")
        return reply

    async def stop(self) -> None:
        self._stopping = True
        async with self._lock:
            for worker in self.workers.values():
                with contextlib.suppress(WorkerError):
                    worker.send(Shutdown())
            for worker in self.workers.values():
                await worker.wait(60)
            self.workers.clear()

    async def watch(self) -> None:
        """Restarts workers that exit on their own (crashes), fresh-identifying their shards."""
        while not self._stopping:
            await asyncio.sleep(2)
            if self._lock.locked():
                continue
            for cluster_id, worker in list(self.workers.items()):
                if worker.process.returncode is None:
                    continue
                _log.error("cluster %d exited with %s; restarting", cluster_id, worker.process.returncode)
                async with self._lock:
                    try:
                        new = await self._boot(worker.spec, worker.generation)
                        new.send(Start())
                        _ = await new.expect(Started, self.boot_timeout)
                        self.workers[cluster_id] = new
                    except (WorkerError, TimeoutError) as e:
                        _log.error("cluster %d failed to restart: %s", cluster_id, e)
