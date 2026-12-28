"""A worker for the multi-host tests: speaks the real supervisor protocol and mesh, never Discord.

An empty file in the ``LUNA_TEST_FAULTS`` directory named ``<stage>-<cluster>`` or
``<stage>-<cluster>-<generation>`` makes the next worker reaching that stage fail once and consumes
the file. ``boot``, ``identify`` and ``freeze`` crash; ``hang-identify`` never reports its shards
ready; ``hang-freeze`` hangs when asked to hand over.

``LUNA_TEST_EVENTS`` names the event log, where an ``overlap`` line means another live worker was
already dispatching the same shards, or any shards of another shard count.
"""

from __future__ import annotations

import asyncio
import contextlib
import os
import subprocess
import sys
import time
from collections.abc import Generator, Sequence
from pathlib import Path
from typing import NoReturn, cast

from luna._native import Cache, SessionState, ShardManager
from luna.cache import CachePolicy
from luna.cluster import ClusterClient, ClusterMessage, MeshSettings, run_worker


class _Shard:
    def __init__(self, shard_id: int, status: str) -> None:
        self.shard_id: int = shard_id
        self.status: str = status


class _Shards:
    def __init__(self, ids: list[int], status: str) -> None:
        self._ids: list[int] = ids
        self.status: str = status

    def shards(self) -> list[_Shard]:
        return [_Shard(shard_id, self.status) for shard_id in self._ids]


def alive(pid: int) -> bool:
    if sys.platform == "win32":
        found = subprocess.run(  # noqa: S603 - fixed program, numeric argument
            ["tasklist", "/FI", f"PID eq {pid}", "/NH", "/FO", "CSV"],  # noqa: S607
            capture_output=True,
            text=True,
            check=False,
        ).stdout
        return f'"{pid}"' in found
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        return True
    # A zombie has exited; it only waits for its parent to collect it.
    stat = Path(f"/proc/{pid}/stat")
    with contextlib.suppress(OSError):
        return stat.read_text().rsplit(")", 1)[1].split()[0] != "Z"
    return True


class EventLog:
    def __init__(self, path: str | None, cluster: int, generation: str, count: int, ids: list[int]) -> None:
        self.path: Path | None = Path(path) if path else None
        self.head: str = f"{cluster} {generation} {os.getpid()} {count} {','.join(map(str, ids))}"
        self.count: int = count
        self.ids: list[int] = ids
        self.is_dispatching: bool = False

    @contextlib.contextmanager
    def _locked(self) -> Generator[Path]:
        """Appends from several processes clobber each other on Windows, and the overlap check needs a settled log."""
        assert self.path is not None
        lock = self.path.with_suffix(".lock")
        while True:
            try:
                lock.mkdir()
                break
            except FileExistsError:
                time.sleep(0.002)
        try:
            yield self.path
        finally:
            lock.rmdir()

    def _append(self, path: Path, event: str, extra: str = "") -> None:
        with path.open("a", encoding="utf-8") as log_file:
            _ = log_file.write(f"{event} {self.head}{' ' + extra if extra else ''}\n")

    def write(self, event: str, extra: str = "") -> None:
        if self.path is None:
            return
        with self._locked() as path:
            self._append(path, event, extra)

    def dispatching(self, *, enabled: bool) -> None:
        if enabled == self.is_dispatching or self.path is None:
            self.is_dispatching = enabled
            return
        with self._locked() as path:
            if enabled:
                for pid in self._conflicts(path):
                    self._append(path, "overlap", str(pid))
            self.is_dispatching = enabled
            self._append(path, "on" if enabled else "off")

    def _conflicts(self, path: Path) -> set[int]:
        """Live workers that the log says are dispatching shards this one is about to run."""
        if not path.exists():
            return set()

        owners: dict[int, tuple[int, set[int]]] = {}
        for line in path.read_text(encoding="utf-8").splitlines():
            event, _cluster, _generation, pid, count, ids, *_ = line.split()
            if event == "on":
                owners[int(pid)] = (int(count), {int(shard_id) for shard_id in ids.split(",")})
            elif event in {"off", "exit"}:
                _ = owners.pop(int(pid), None)

        mine = set(self.ids)
        return {
            pid
            for pid, (count, ids) in owners.items()
            if pid != os.getpid() and (count != self.count or ids & mine) and alive(pid)
        }


class FakeBot:
    def __init__(self) -> None:
        self._ids: list[int] = [int(shard_id) for shard_id in os.environ["LUNA_SHARD_IDS"].split(",")]
        self._count: int = int(os.environ["LUNA_SHARD_COUNT"])
        self.generation: str = os.environ["LUNA_GENERATION"]
        self._cache: Cache = Cache(CachePolicy().to_native())
        self._cluster: ClusterClient = ClusterClient(lambda: (self._ids, self._count), settings=MeshSettings.from_env())
        self._shards: _Shards = _Shards(self._ids, "ready")
        self.log: EventLog = EventLog(
            os.environ.get("LUNA_TEST_EVENTS"), self._cluster.id, self.generation, self._count, self._ids
        )

        @self._cluster.handler("whoami")
        async def whoami(message: ClusterMessage) -> list[object]:
            del message
            return [self._cluster.id, self.generation, os.environ.get("LUNA_HOST_CLUSTER_COUNT")]

    def _fault(self, stage: str) -> bool:
        faults = os.environ.get("LUNA_TEST_FAULTS")
        if not faults:
            return False

        cluster_id = self._cluster.id
        for name in (f"{stage}-{cluster_id}-{self.generation}", f"{stage}-{cluster_id}"):
            try:
                (Path(faults) / name).unlink()
            except FileNotFoundError:
                continue
            return True
        return False

    def _crash(self, code: int) -> NoReturn:
        self.log.write("crash", str(code))
        os._exit(code)

    @property
    def cache(self) -> Cache:
        return self._cache

    @property
    def shards(self) -> ShardManager:
        return cast("ShardManager", cast("object", self._shards))

    @property
    def snapshot_key(self) -> bytes | None:
        return None

    @property
    def cluster(self) -> ClusterClient:
        return self._cluster

    async def prepare(self) -> None:
        if self._fault("boot"):
            self._crash(3)
        await self._cluster.start()

    async def connect(self, sessions: Sequence[SessionState] | None = None, *, dispatch: bool = True) -> None:
        del sessions
        if self._fault("hang-identify"):
            self._shards.status = "identifying"
        self.log.dispatching(enabled=dispatch)
        if self._fault("identify"):
            self._crash(4)

    async def handoff(self, snapshot_path: Path | None = None) -> list[SessionState]:
        if self._fault("freeze"):
            self._crash(5)
        if self._fault("hang-freeze"):
            _ = await asyncio.Event().wait()
        self.log.dispatching(enabled=False)
        if snapshot_path is not None:
            _ = await asyncio.to_thread(snapshot_path.write_bytes, b"not a snapshot")
        return []

    async def close(self, *, keep_sessions: bool | None = None) -> None:
        self.log.dispatching(enabled=False)
        self.log.write("close", "keep" if keep_sessions else "drop")
        await self._cluster.close()

    def set_dispatch(self, enabled: bool) -> None:
        self.log.dispatching(enabled=enabled)

    async def on_supervisor_command(self, name: str, args: Sequence[str]) -> str:
        if (name, list(args)) == ("crash", []):
            self._crash(6)
        match name, list(args):
            case "whoami", []:
                return repr(await self._cluster.request(self._cluster.id, "whoami"))
            case "ask", [target]:
                return repr(await self._cluster.request(int(target), "whoami", within=5))
            case "census", []:
                replies = await self._cluster.broadcast("whoami", within=5)
                return repr(sorted(cluster for cluster, reply in replies.items() if isinstance(reply, list)))
            case _:
                msg = f"unknown command {name!r}"
                raise ValueError(msg)


if __name__ == "__main__":
    bot = FakeBot()
    asyncio.run(run_worker(bot))
    bot.log.write("exit")
