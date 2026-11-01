"""Where scheduled jobs live between being scheduled and being run.

A store is split by shard: every job belongs to one shard, and a process only reads and
writes the jobs of the shards it owns. That is what lets several clusters share one store
without locks or atomic commands, and it keeps a write down to one shard's jobs.

:class:`MemoryStore` keeps jobs for the life of the process. :class:`FileStore` writes one
JSON file per shard and :class:`RedisStore` one Redis key per shard; both survive restarts,
rolling restarts and resharding, and Redis also works across hosts. Anything else, such as
a database, implements :class:`JobStore`, or :class:`PartitionedStore` to reuse the
in-memory index and only say where each shard's jobs are saved.
"""

from __future__ import annotations

import asyncio
import bisect
import contextlib
import logging
import os
from collections.abc import Collection, Iterator, Sequence
from pathlib import Path
from typing import Protocol, override

import msgspec

from luna._native import RedisStore as RedisConnection
from luna.errors import LunaError

__all__ = (
    "FileStore",
    "JobStore",
    "MemoryStore",
    "PartitionedStore",
    "RedisStore",
    "StoredJob",
    "shard_for",
)

_log = logging.getLogger("luna.tasks")


def shard_for(guild_id: int, shard_count: int) -> int:
    """The shard Discord delivers ``guild_id``'s events on."""
    return (guild_id >> 22) % max(1, shard_count)


class StoredJob(msgspec.Struct, frozen=True, kw_only=True):
    """A job as a store keeps it. ``data`` is the payload, already encoded as JSON."""

    id: str
    name: str
    data: msgspec.Raw
    run_at: float
    shard: int
    created_at: float
    key: str | None = None
    guild_id: int | None = None
    every: float | None = None
    attempt: int = 0


class JobStore(Protocol):
    """Storage for scheduled jobs. Only the scheduler calls these, from one event loop.

    ``open`` is called when the bot goes live, with the shards this process owns; every other
    method only concerns jobs on those shards. ``close`` is called when it stops being live
    and must leave every job in place for the next ``open``.
    """

    async def open(self, shard_ids: Sequence[int], shard_count: int) -> None: ...
    async def close(self) -> None: ...
    async def put(self, job: StoredJob) -> None:
        """Inserts ``job``, or replaces the job with the same id."""
        ...

    async def delete(self, job_id: str) -> bool: ...
    async def get(self, job_id: str) -> StoredJob | None: ...
    async def find(self, name: str, *, key: str | None = None, prefix: str | None = None) -> list[StoredJob]:
        """Jobs called ``name``, optionally only the one with ``key`` or those whose key starts with ``prefix``."""
        ...

    async def due(
        self, before: float, *, names: Collection[str], exclude: Collection[str], limit: int
    ) -> list[StoredJob]:
        """Up to ``limit`` jobs with ``run_at <= before``, earliest first."""
        ...

    async def next_run_at(self, *, names: Collection[str], exclude: Collection[str]) -> float | None: ...


class MemoryStore(JobStore):
    """Keeps jobs in this process only. Fine for tests and for bots that can lose them on restart."""

    __slots__: tuple[str, ...] = ("_by_key", "_jobs", "_order")

    _jobs: dict[str, StoredJob]
    _order: list[tuple[float, str]]
    _by_key: dict[tuple[str, str], str]

    def __init__(self) -> None:
        self._jobs = {}
        self._order = []
        self._by_key = {}

    @override
    async def open(self, shard_ids: Sequence[int], shard_count: int) -> None:
        pass

    @override
    async def close(self) -> None:
        pass

    @override
    async def put(self, job: StoredJob) -> None:
        self._insert(job)

    @override
    async def delete(self, job_id: str) -> bool:
        return self._remove(job_id) is not None

    @override
    async def get(self, job_id: str) -> StoredJob | None:
        return self._jobs.get(job_id)

    @override
    async def find(self, name: str, *, key: str | None = None, prefix: str | None = None) -> list[StoredJob]:
        if key is not None:
            job_id = self._by_key.get((name, key))
            return [self._jobs[job_id]] if job_id is not None else []
        return [
            job
            for job in self._in_order()
            if job.name == name and (prefix is None or (job.key is not None and job.key.startswith(prefix)))
        ]

    @override
    async def due(
        self, before: float, *, names: Collection[str], exclude: Collection[str], limit: int
    ) -> list[StoredJob]:
        out: list[StoredJob] = []
        for job in self._in_order():
            if job.run_at > before or len(out) >= limit:
                break
            if job.name in names and job.id not in exclude:
                out.append(job)
        return out

    @override
    async def next_run_at(self, *, names: Collection[str], exclude: Collection[str]) -> float | None:
        return next((job.run_at for job in self._in_order() if job.name in names and job.id not in exclude), None)

    def _in_order(self) -> Iterator[StoredJob]:
        for _, job_id in self._order:
            yield self._jobs[job_id]

    def _insert(self, job: StoredJob) -> None:
        _ = self._remove(job.id)
        self._jobs[job.id] = job
        bisect.insort(self._order, (job.run_at, job.id))
        if job.key is not None:
            self._by_key[job.name, job.key] = job.id

    def _remove(self, job_id: str) -> StoredJob | None:
        job = self._jobs.pop(job_id, None)
        if job is None:
            return None
        i = bisect.bisect_left(self._order, (job.run_at, job.id))
        del self._order[i]
        if job.key is not None and self._by_key.get((job.name, job.key)) == job.id:
            del self._by_key[job.name, job.key]
        return job

    def _clear(self) -> None:
        self._jobs.clear()
        self._order.clear()
        self._by_key.clear()


_jobs_decoder = msgspec.json.Decoder(list[StoredJob])
_layouts_decoder = msgspec.json.Decoder(list[int])
_encoder = msgspec.json.Encoder()


class PartitionedStore(MemoryStore):
    """A :class:`MemoryStore` that also saves each shard's jobs as one blob somewhere durable.

    Subclasses say where the blob for ``(layout, shard)`` lives, ``layout`` being the shard
    count. Changes made in the same event loop iteration are saved together, one write per
    changed shard, and ``put`` and ``delete`` return once theirs is saved.

    After resharding, a shard with no blob in the new layout takes its jobs from the previous
    layouts' blobs, routed by guild; the old blobs are left in place. If the old generation
    runs a job in the moment both are live, it can run twice, as at-least-once allows.
    """

    __slots__: tuple[str, ...] = ("_dirty", "_lock", "_pending", "_shard_count")

    _shard_count: int
    _dirty: set[int]
    _pending: asyncio.Task[None] | None
    _lock: asyncio.Lock

    def __init__(self) -> None:
        super().__init__()
        self._shard_count = 0
        self._dirty = set()
        self._pending = None
        self._lock = asyncio.Lock()

    async def read_partition(self, layout: int, shard: int) -> bytes | None:
        """The blob for ``shard`` in ``layout``, or None if it was never written."""
        del layout, shard
        raise NotImplementedError

    async def write_partitions(self, layout: int, blobs: dict[int, bytes]) -> None:
        """Saves each shard's blob. Each must be replaced whole, never left half written."""
        del layout, blobs
        raise NotImplementedError

    async def previous_partitions(self, layout: int) -> list[bytes]:
        """Every blob saved under a layout other than ``layout``."""
        del layout
        raise NotImplementedError

    async def prepare(self, layout: int) -> None:
        """Runs at the start of every :meth:`open`, before anything is read."""
        del layout

    @override
    async def open(self, shard_ids: Sequence[int], shard_count: int) -> None:
        self._shard_count = shard_count
        await self.prepare(shard_count)
        jobs: list[StoredJob] = []
        missing: set[int] = set()
        for shard in shard_ids:
            blob = await self.read_partition(shard_count, shard)
            if blob is None:
                missing.add(shard)
            else:
                jobs.extend(_jobs_decoder.decode(blob))
        migrated = 0
        if missing:
            for blob in await self.previous_partitions(shard_count):
                try:
                    old = _jobs_decoder.decode(blob)
                except msgspec.DecodeError as e:
                    _log.warning("skipping an unreadable list of scheduled jobs: %s", e)
                    continue
                for job in old:
                    shard = shard_for(job.guild_id, shard_count) if job.guild_id is not None else job.shard
                    if shard in missing:
                        jobs.append(msgspec.structs.replace(job, shard=shard))
                        migrated += 1
        if migrated:
            _log.info("took %d scheduled jobs over from a previous shard layout", migrated)
        self._clear()
        for job in jobs:
            self._insert(job)
        # Saving every missing shard, even empty, records that it exists in this layout.
        self._dirty.update(missing)
        await self._commit()

    @override
    async def close(self) -> None:
        await self._commit()

    @override
    async def put(self, job: StoredJob) -> None:
        old = self._jobs.get(job.id)
        self._insert(job)
        if old is not None:
            self._dirty.add(old.shard)
        self._dirty.add(job.shard)
        await self._commit()

    @override
    async def delete(self, job_id: str) -> bool:
        job = self._remove(job_id)
        if job is None:
            return False
        self._dirty.add(job.shard)
        await self._commit()
        return True

    async def _commit(self) -> None:
        if self._dirty and self._pending is None:
            self._pending = asyncio.get_running_loop().create_task(self._write(), name="luna-job-store-write")
        if self._pending is not None:
            await asyncio.shield(self._pending)

    async def _write(self) -> None:
        # Changes made in this event loop iteration join this write.
        await asyncio.sleep(0)
        async with self._lock:
            # Cleared before writing, so a change made during the write schedules the next one.
            self._pending = None
            dirty, self._dirty = self._dirty, set()
            partitions: dict[int, list[StoredJob]] = {shard: [] for shard in dirty}
            for job in self._jobs.values():
                if job.shard in partitions:
                    partitions[job.shard].append(job)
            blobs = {shard: _encoder.encode(jobs) for shard, jobs in partitions.items()}
            try:
                await self.write_partitions(self._shard_count, blobs)
            except BaseException:
                # Still dirty: the next change, or close(), tries again.
                self._dirty |= dirty
                raise


class FileStore(PartitionedStore):
    """Keeps jobs in ``directory``, one JSON file per shard, so they survive restarts.

    Files live under ``directory/<shard count>/`` and are replaced atomically, so a crash
    leaves either the old or the new list. Processes on one host can share the directory.
    """

    __slots__: tuple[str, ...] = ("_root",)

    _root: Path

    def __init__(self, directory: str | os.PathLike[str]) -> None:
        super().__init__()
        self._root = Path(directory)

    @override
    async def read_partition(self, layout: int, shard: int) -> bytes | None:
        path = self._root / str(layout) / f"{shard}.json"
        return await asyncio.to_thread(lambda: path.read_bytes() if path.exists() else None)

    @override
    async def write_partitions(self, layout: int, blobs: dict[int, bytes]) -> None:
        await asyncio.to_thread(self._write_files, self._root / str(layout), blobs)

    @override
    async def previous_partitions(self, layout: int) -> list[bytes]:
        return await asyncio.to_thread(self._read_previous, layout)

    def _read_previous(self, layout: int) -> list[bytes]:
        if not self._root.is_dir():
            return []
        return [
            path.read_bytes()
            for directory in sorted(self._root.iterdir())
            if directory.is_dir() and directory.name.isdigit() and int(directory.name) != layout
            for path in sorted(directory.glob("*.json"))
        ]

    @staticmethod
    def _write_files(directory: Path, blobs: dict[int, bytes]) -> None:
        directory.mkdir(parents=True, exist_ok=True)
        for shard, data in blobs.items():
            path = directory / f"{shard}.json"
            tmp = path.with_suffix(".json.tmp")
            with tmp.open("wb") as f:
                _ = f.write(data)
                f.flush()
                os.fsync(f.fileno())
            try:
                _ = tmp.replace(path)
            except OSError:
                with contextlib.suppress(OSError):
                    tmp.unlink()
                raise


_LAYOUTS_KEY = "jobs:layouts"


def _partition_key(layout: int, shard: int) -> str:
    return f"jobs:{layout}:{shard}"


class RedisStore(PartitionedStore):
    """Keeps jobs in Redis, one key per shard, so they survive restarts and work across hosts.

    ``RedisStore()`` shares the bot's connection and key prefix (``Bot(redis_url=...)``);
    ``RedisStore(url, prefix=...)`` opens its own. Keys are ``<prefix>:jobs:<shard
    count>:<shard>``, plus ``<prefix>:jobs:layouts``, the shard counts used so far. Because a
    shard's key has one writer, plain ``SET`` and ``GET`` are enough: no locks or scripts.
    """

    __slots__: tuple[str, ...] = ("_connection", "_prefix", "_url")

    _url: str | None
    _prefix: str
    _connection: RedisConnection | None

    def __init__(self, url: str | None = None, *, prefix: str = "luna") -> None:
        super().__init__()
        self._url = url
        self._prefix = prefix
        self._connection = None

    def attach(self, connection: RedisConnection) -> None:
        """Uses ``connection`` unless this store was given its own URL. The bot calls this."""
        if self._url is None:
            self._connection = connection

    @override
    async def prepare(self, layout: int) -> None:
        if self._connection is None:
            if self._url is None:
                msg = "RedisStore() without a URL needs Bot(redis_url=...)"
                raise LunaError(msg)
            self._connection = await RedisConnection.connect(self._url, self._prefix)
        # Every process of one generation writes the same list, so their writes agree.
        layouts = await self._layouts()
        if layout not in layouts:
            await self._redis().put_bytes(_LAYOUTS_KEY, _encoder.encode(sorted({*layouts, layout})))

    @override
    async def read_partition(self, layout: int, shard: int) -> bytes | None:
        return await self._redis().get_bytes(_partition_key(layout, shard))

    @override
    async def write_partitions(self, layout: int, blobs: dict[int, bytes]) -> None:
        redis = self._redis()
        _ = await asyncio.gather(*(redis.put_bytes(_partition_key(layout, s), blob) for s, blob in blobs.items()))

    @override
    async def previous_partitions(self, layout: int) -> list[bytes]:
        redis = self._redis()
        keys = [_partition_key(old, s) for old in await self._layouts() if old != layout for s in range(old)]
        blobs = await asyncio.gather(*(redis.get_bytes(key) for key in keys))
        return [blob for blob in blobs if blob is not None]

    async def _layouts(self) -> list[int]:
        raw = await self._redis().get_bytes(_LAYOUTS_KEY)
        return _layouts_decoder.decode(raw) if raw is not None else []

    def _redis(self) -> RedisConnection:
        if self._connection is None:
            msg = "the job store is not open"
            raise LunaError(msg)
        return self._connection
