"""Runs scheduled jobs: persisted one-off and repeating runs of a :class:`JobType`.

Where :func:`luna.tasks.loop` repeats code on a fixed schedule, the scheduler runs work that
the bot decides on while it is running, such as a reminder, a temporary ban or a giveaway
ending, and keeps it in a :class:`~luna.tasks.stores.JobStore` until it has run.

Like loops, jobs only run while the bot is live, so a rolling restart never runs one in both
workers. Delivery is at least once: a job that was running when its process died runs again,
so handlers should tolerate a repeat. A job that is due while the bot is down runs as soon
as it is back, unless its type sets ``max_lateness``.
"""

from __future__ import annotations

import asyncio
import contextlib
import logging
import math
import time
import uuid
from collections.abc import Awaitable, Callable, Sequence
from datetime import UTC, datetime, timedelta
from weakref import WeakValueDictionary

import msgspec

from luna.errors import LunaError
from luna.metrics import MetricsSink, NullSink
from luna.tasks.jobs import DEFAULT_BACKOFF, Job, JobDecorator, JobType, JobTypeBase, PayloadError, make_job_type
from luna.tasks.stores import JobStore, MemoryStore, StoredJob, shard_for

__all__ = ("Scheduler",)

_log = logging.getLogger("luna.tasks")

type ErrorHandler = Callable[[Job[object], Exception], None]
type ShardSource = Callable[[], tuple[Sequence[int], int]]

# Upper bound on one sleep, so a jump in the wall clock is noticed within this long.
_MAX_SLEEP = 60.0
_STORE_RETRY = 5.0


class Scheduler:
    """Runs jobs from a store. The bot's is ``bot.scheduler``; see :mod:`luna.tasks.scheduler`."""

    __slots__: tuple[str, ...] = (
        "_cancelled",
        "_key_locks",
        "_metrics",
        "_on_error",
        "_opened",
        "_ready",
        "_running",
        "_shards",
        "_stopping",
        "_store",
        "_task",
        "_types",
        "_wake",
        "max_concurrency",
    )

    max_concurrency: int
    _store: JobStore
    _shards: ShardSource
    _metrics: MetricsSink
    _types: dict[str, JobTypeBase]
    _running: dict[str, asyncio.Task[None]]
    _cancelled: set[str]
    _key_locks: WeakValueDictionary[tuple[str, str], asyncio.Lock]
    _wake: asyncio.Event
    _ready: asyncio.Event
    _opened: bool
    _task: asyncio.Task[None] | None
    _stopping: asyncio.Task[None] | None
    _on_error: ErrorHandler | None

    def __init__(
        self,
        store: JobStore | None = None,
        *,
        shards: ShardSource | None = None,
        max_concurrency: int = 64,
        metrics: MetricsSink | None = None,
    ) -> None:
        if max_concurrency < 1:
            raise ValueError("max_concurrency must be at least 1")
        self.max_concurrency = max_concurrency
        self._store = store if store is not None else MemoryStore()
        self._shards = shards if shards is not None else (lambda: ((0,), 1))
        self._metrics = metrics if metrics is not None else NullSink()
        self._types = {}
        self._running = {}
        self._cancelled = set()
        self._key_locks = WeakValueDictionary()
        self._wake = asyncio.Event()
        self._ready = asyncio.Event()
        self._opened = False
        self._task = None
        self._stopping = None
        self._on_error = None

    @property
    def store(self) -> JobStore:
        return self._store

    @property
    def is_running(self) -> bool:
        return self._task is not None and not self._task.done()

    @property
    def job_types(self) -> dict[str, JobTypeBase]:
        return dict(self._types)

    def job(
        self,
        name: str | None = None,
        *,
        retries: int = 0,
        backoff: timedelta = DEFAULT_BACKOFF,
        max_lateness: timedelta | None = None,
    ) -> JobDecorator:
        """Registers an async function as a job type.

        ``name`` is what stored jobs refer to it by, so it must stay the same across deploys;
        it defaults to the function's name. A run that raises is tried again up to
        ``retries`` times, after ``backoff``, doubling each time. ``max_lateness`` drops runs
        that come due more than that long ago, as after an outage; a repeating job then waits
        for its next slot.
        """

        def decorator(fn: Callable[..., Awaitable[None]]) -> JobType[object]:
            job_type = make_job_type(
                fn,
                name=name,
                retries=retries,
                backoff=backoff,
                max_lateness=max_lateness,
            )
            self.register(job_type)
            return job_type

        return decorator  # pyright: ignore[reportReturnType] - the overloads narrow what the function returns

    def register(self, job_type: JobTypeBase) -> None:
        """Lets jobs called ``job_type.name`` run. Jobs of an unregistered name wait in the store."""
        existing = self._types.get(job_type.name)
        if existing is not None and existing is not job_type:
            msg = f"a job type named {job_type.name!r} is already registered"
            raise LunaError(msg)
        self._types[job_type.name] = job_type
        job_type.attach(self)
        self._wake.set()

    def unregister(self, job_type: JobTypeBase) -> None:
        """Stops running ``job_type``'s jobs. They stay stored and run once it is registered again."""
        if self._types.get(job_type.name) is job_type:
            del self._types[job_type.name]

    def on_error(self, handler: ErrorHandler | None) -> None:
        """Replaces the default handler for a run that failed for good, which logs the exception."""
        self._on_error = handler

    async def get(self, job_id: str) -> Job[object] | None:
        await self._wait_ready()
        stored = await self._store.get(job_id)
        if stored is None:
            return None
        job_type = self._types.get(stored.name)
        if job_type is not None:
            return job_type.wrap(self, stored)
        return Job(self, stored, msgspec.json.decode(stored.data, type=object))

    async def cancel(self, job_id: str) -> bool:
        """Removes a pending job. False if there is none. A run in progress finishes, but does not repeat."""
        await self._wait_ready()
        if job_id in self._running:
            self._cancelled.add(job_id)
        return await self._store.delete(job_id)

    async def find(self, name: str, *, key: str | None = None, prefix: str | None = None) -> list[StoredJob]:
        await self._wait_ready()
        return await self._store.find(name, key=key, prefix=prefix)

    async def schedule[P](
        self,
        job_type: JobType[P],
        data: P | None,
        *,
        at: datetime | None,
        after: timedelta | None,
        every: timedelta | None,
        key: str | None,
        guild_id: int | None,
        shard: int | None,
        replace: bool,
    ) -> Job[P]:
        """Stores a run of ``job_type``. :meth:`JobType.schedule` documents the options."""
        now = time.time()
        run_at = _resolve_time(now, at=at, after=after, every=every)
        if every is not None and every <= timedelta(0):
            raise ValueError("every must be positive")
        # Encoding and decoding here reports a bad payload to the caller, not to a run hours later.
        raw = msgspec.json.encode(data)
        value = job_type.decode(raw)
        await self._wait_ready()
        stored = StoredJob(
            id=uuid.uuid4().hex,
            name=job_type.name,
            data=msgspec.Raw(raw),
            run_at=run_at,
            shard=self._route(guild_id, shard),
            created_at=now,
            key=key,
            guild_id=guild_id,
            every=every.total_seconds() if every is not None else None,
        )
        if key is None:
            await self._store.put(stored)
        else:
            lock = self._key_locks.get((job_type.name, key))
            if lock is None:
                lock = self._key_locks[job_type.name, key] = asyncio.Lock()
            async with lock:
                for existing in await self._store.find(job_type.name, key=key):
                    if not replace:
                        return Job(self, existing, job_type.decode(existing.data))
                    _ = await self.cancel(existing.id)
                await self._store.put(stored)
        self._wake.set()
        return Job(self, stored, value)

    def start(self) -> None:
        """Opens the store and starts running due jobs. Does nothing if already running."""
        if self._task is not None:
            return
        self._task = asyncio.get_running_loop().create_task(self._run(self._stopping), name="luna-scheduler")

    def pause(self) -> None:
        """Begins :meth:`stop` without waiting for it."""
        self._begin_stop(10.0)

    async def stop(self, grace: float = 10.0) -> None:
        """Stops taking jobs, waits up to ``grace`` seconds for running ones, then closes the store.

        Runs still going after that are cancelled and stay stored, so they run again later.
        """
        self._begin_stop(grace)
        if self._stopping is not None:
            await asyncio.shield(self._stopping)

    def _begin_stop(self, grace: float) -> None:
        task, self._task = self._task, None
        if task is None:
            return
        self._ready.clear()
        self._stopping = asyncio.get_running_loop().create_task(
            self._shutdown(task, self._stopping, grace), name="luna-scheduler-stop"
        )

    async def _wait_ready(self) -> None:
        if self._task is None:
            msg = "jobs can be scheduled while the bot is live: from a command, a listener or a loop"
            raise LunaError(msg)
        _ = await self._ready.wait()

    def _route(self, guild_id: int | None, shard: int | None) -> int:
        owned, count = self._shards()
        if guild_id is not None:
            if shard is not None:
                raise ValueError("give guild_id or shard, not both")
            shard = shard_for(guild_id, count)
        elif shard is None:
            shard = owned[0]
        if shard not in owned:
            msg = f"shard {shard} belongs to another process; schedule this job from there"
            raise LunaError(msg)
        return shard

    async def _run(self, previous: asyncio.Task[None] | None) -> None:
        if previous is not None:
            with contextlib.suppress(Exception):
                await previous
        owned, count = self._shards()
        await self._store.open(owned, count)
        self._opened = True
        self._ready.set()
        while True:
            self._wake.clear()
            try:
                delay = await self._tick()
            except Exception:  # noqa: BLE001 - a failing store must not stop the scheduler for good
                _log.exception("could not read scheduled jobs; retrying in %.0fs", _STORE_RETRY)
                delay = _STORE_RETRY
            with contextlib.suppress(TimeoutError):
                async with asyncio.timeout(delay):
                    _ = await self._wake.wait()

    async def _tick(self) -> float:
        """Starts every due job there is room for, then returns how long to sleep."""
        names = self._types.keys()
        free = self.max_concurrency - len(self._running)
        if free <= 0:
            return _MAX_SLEEP  # a finishing run wakes the loop
        for stored in await self._store.due(time.time(), names=names, exclude=self._running, limit=free):
            self._launch(stored)
        if len(self._running) >= self.max_concurrency:
            return _MAX_SLEEP
        next_at = await self._store.next_run_at(names=names, exclude=self._running)
        if next_at is None:
            return _MAX_SLEEP
        return min(_MAX_SLEEP, max(0.0, next_at - time.time()))

    def _launch(self, stored: StoredJob) -> None:
        task = asyncio.get_running_loop().create_task(self._execute(stored), name=f"luna-job-{stored.name}")
        self._running[stored.id] = task

        def done(t: asyncio.Task[None]) -> None:
            _ = self._running.pop(stored.id, None)
            self._wake.set()
            if not t.cancelled() and (error := t.exception()) is not None:
                _log.error("could not record the outcome of job %s (%s)", stored.name, stored.id, exc_info=error)

        task.add_done_callback(done)

    async def _execute(self, stored: StoredJob) -> None:
        job_type = self._types.get(stored.name)
        if job_type is None:
            return
        labels = {"job": stored.name}
        now = time.time()
        lateness = max(0.0, now - stored.run_at)
        max_lateness = job_type.max_lateness
        if max_lateness is not None and lateness > max_lateness.total_seconds():
            _log.info("skipping job %s (%s): %.0fs late", stored.name, stored.id, lateness)
            self._metrics.increment("luna_jobs_total", labels={**labels, "outcome": "expired"})
            await self._done(stored, now)
            return
        self._metrics.observe("luna_job_lateness_seconds", lateness, labels)
        started = time.perf_counter()
        try:
            await job_type.run_stored(self, stored)
        except PayloadError as e:
            # The handler's payload type changed under a stored job; retrying cannot help.
            _log.error(
                "dropping job %s (%s), whose payload no longer decodes (%s): %s",
                stored.name,
                stored.id,
                e,
                bytes(stored.data).decode(errors="replace"),
            )
            self._metrics.increment("luna_jobs_total", labels={**labels, "outcome": "invalid"})
            self._cancelled.discard(stored.id)
            _ = await self._store.delete(stored.id)
            return
        except Exception as e:  # noqa: BLE001 - a failed run is retried or reported, never raised
            await self._failed(job_type, stored, e)
        else:
            self._metrics.increment("luna_jobs_total", labels={**labels, "outcome": "ok"})
            await self._done(stored, time.time())
        finally:
            self._metrics.observe("luna_job_duration_seconds", time.perf_counter() - started, labels)

    async def _failed(self, job_type: JobTypeBase, stored: StoredJob, error: Exception) -> None:
        attempt = stored.attempt + 1
        labels = {"job": stored.name}
        if attempt <= job_type.retries and stored.id not in self._cancelled:
            delay = job_type.retry_delay(attempt)
            _log.warning(
                "job %s (%s) raised %r; retry %d of %d in %.0fs",
                stored.name,
                stored.id,
                error,
                attempt,
                job_type.retries,
                delay,
            )
            self._metrics.increment("luna_jobs_total", labels={**labels, "outcome": "retry"})
            await self._store.put(msgspec.structs.replace(stored, run_at=time.time() + delay, attempt=attempt))
            return
        self._metrics.increment("luna_jobs_total", labels={**labels, "outcome": "failed"})
        self._report(job_type, stored, error)
        await self._done(stored, time.time())

    async def _done(self, stored: StoredJob, now: float) -> None:
        """Removes a finished job, or moves a repeating one to its next slot after ``now``."""
        if stored.id in self._cancelled:
            self._cancelled.discard(stored.id)
            return
        if stored.every is None:
            _ = await self._store.delete(stored.id)
            return
        missed = max(0, math.floor((now - stored.run_at) / stored.every))
        next_at = stored.run_at + stored.every * (missed + 1)
        await self._store.put(msgspec.structs.replace(stored, run_at=next_at, attempt=0))

    def _report(self, job_type: JobTypeBase, stored: StoredJob, error: Exception) -> None:
        if self._on_error is None:
            _log.error("job %s (%s) failed", stored.name, stored.id, exc_info=error)
            return
        try:
            job = job_type.wrap(self, stored)
        except (msgspec.ValidationError, msgspec.DecodeError):
            job = Job(self, stored, msgspec.json.decode(stored.data, type=object))
        self._on_error(job, error)

    async def _shutdown(self, task: asyncio.Task[None], previous: asyncio.Task[None] | None, grace: float) -> None:
        _ = task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await task
        if previous is not None:
            with contextlib.suppress(Exception):
                await previous
        running = list(self._running.values())
        if running:
            _, late = await asyncio.wait(running, timeout=grace)
            for t in late:
                _ = t.cancel()
            _ = await asyncio.gather(*late, return_exceptions=True)
        self._cancelled.clear()
        if self._opened:
            self._opened = False
            await self._store.close()


def _resolve_time(now: float, *, at: datetime | None, after: timedelta | None, every: timedelta | None) -> float:
    if at is not None and after is not None:
        raise ValueError("give at or after, not both")
    if at is not None:
        # Naive datetimes are read as UTC, as loop times are.
        return (at if at.tzinfo is not None else at.replace(tzinfo=UTC)).timestamp()
    if after is not None:
        return now + after.total_seconds()
    if every is not None:
        return now + every.total_seconds()
    return now
