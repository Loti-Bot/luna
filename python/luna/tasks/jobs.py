"""Job types: what a scheduled job does, and the handles ``schedule`` returns.

A job type wraps one async function. Its first parameter's annotation is the payload type,
so a job is scheduled with a typed value and its handler receives that same type back,
decoded and validated, even after a restart::

    class Reminder(msgspec.Struct):
        channel_id: int
        user_id: int
        text: str

    @bot.scheduler.job(retries=3)
    async def remind(reminder: Reminder) -> None: ...

    await remind.schedule(Reminder(...), after=timedelta(minutes=10))

A handler that also wants the run's details (id, key, attempt, how late it is) takes a
second parameter, ``job: Job[Reminder]``. A handler with no parameters has no payload.
"""

from __future__ import annotations

import math
import time
import types
from collections.abc import Awaitable, Callable
from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING, Protocol, overload, override
from weakref import WeakKeyDictionary

import msgspec

from luna._introspect import parameters

if TYPE_CHECKING:
    from luna.tasks.stores import StoredJob

__all__ = ("CogJob", "CogJobDecorator", "Job", "JobDecorator", "JobType", "PayloadError", "job")


class PayloadError(Exception):
    """A stored job's payload no longer decodes as its handler's parameter type."""


DEFAULT_BACKOFF = timedelta(seconds=30)


class Scheduler(Protocol):
    """What jobs need from :class:`luna.tasks.Scheduler`."""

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
    ) -> Job[P]: ...
    async def find(self, name: str, *, key: str | None = None, prefix: str | None = None) -> list[StoredJob]: ...
    async def cancel(self, job_id: str) -> bool: ...


class Job[P]:
    """One scheduled run of a :class:`JobType`, with its decoded payload in ``data``."""

    __slots__: tuple[str, ...] = (
        "_scheduler",
        "attempt",
        "created_at",
        "data",
        "every",
        "guild_id",
        "id",
        "key",
        "name",
        "run_at",
        "shard",
    )

    id: str
    name: str
    data: P
    run_at: datetime
    key: str | None
    guild_id: int | None
    shard: int
    every: timedelta | None
    attempt: int
    created_at: datetime
    _scheduler: Scheduler

    def __init__(self, scheduler: Scheduler, stored: StoredJob, data: P) -> None:
        self._scheduler = scheduler
        self.id = stored.id
        self.name = stored.name
        self.data = data
        self.run_at = datetime.fromtimestamp(stored.run_at, UTC)
        self.key = stored.key
        self.guild_id = stored.guild_id
        self.shard = stored.shard
        self.every = timedelta(seconds=stored.every) if stored.every is not None else None
        self.attempt = stored.attempt
        self.created_at = datetime.fromtimestamp(stored.created_at, UTC)

    @property
    def lateness(self) -> timedelta:
        """How far past ``run_at`` it is now; zero if it is not due yet."""
        return timedelta(seconds=max(0.0, time.time() - self.run_at.timestamp()))

    async def cancel(self) -> bool:
        """Removes the job. False if it already ran or was cancelled. A run in progress finishes."""
        return await self._scheduler.cancel(self.id)

    @override
    def __repr__(self) -> str:
        key = f" key={self.key!r}" if self.key is not None else ""
        return f"<Job {self.name} id={self.id}{key} run_at={self.run_at.isoformat()}>"


class JobTypeBase:
    """The part of a job type the scheduler drives, independent of the payload type."""

    __slots__: tuple[str, ...] = ("_scheduler", "backoff", "max_lateness", "name", "retries")

    name: str
    retries: int
    backoff: timedelta
    max_lateness: timedelta | None
    _scheduler: Scheduler | None

    def __init__(self, name: str, *, retries: int, backoff: timedelta, max_lateness: timedelta | None) -> None:
        if retries < 0:
            raise ValueError("retries cannot be negative")
        if backoff <= timedelta(0):
            raise ValueError("backoff must be positive")
        self.name = name
        self.retries = retries
        self.backoff = backoff
        self.max_lateness = max_lateness
        self._scheduler = None

    def attach(self, scheduler: Scheduler | None) -> None:
        self._scheduler = scheduler

    def retry_delay(self, attempt: int) -> float:
        """Seconds before retry number ``attempt``: the backoff, doubling each time, at most an hour."""
        base = self.backoff.total_seconds()
        return min(math.ldexp(base, attempt - 1), max(base, 3600.0))

    async def run_stored(self, scheduler: Scheduler, stored: StoredJob) -> None:
        """Decodes ``stored`` and runs the handler. Raises :class:`PayloadError` if it does not decode."""
        del scheduler, stored
        raise NotImplementedError

    def wrap(self, scheduler: Scheduler, stored: StoredJob) -> Job[object]:
        del scheduler, stored
        raise NotImplementedError


class JobType[P](JobTypeBase):
    """A kind of job, made by ``@bot.scheduler.job()`` or, on a cog, ``@job()``."""

    __slots__: tuple[str, ...] = ("_call", "_decoder")

    _call: Callable[[Job[P]], Awaitable[None]]
    _decoder: msgspec.json.Decoder[P] | None

    def __init__(
        self,
        name: str,
        call: Callable[[Job[P]], Awaitable[None]],
        decoder: msgspec.json.Decoder[P] | None,
        *,
        retries: int = 0,
        backoff: timedelta = DEFAULT_BACKOFF,
        max_lateness: timedelta | None = None,
    ) -> None:
        super().__init__(name, retries=retries, backoff=backoff, max_lateness=max_lateness)
        self._call = call
        self._decoder = decoder

    @overload
    async def schedule(
        self: JobType[None],
        data: None = None,
        /,
        *,
        at: datetime | None = None,
        after: timedelta | None = None,
        every: timedelta | None = None,
        key: str | None = None,
        guild_id: int | None = None,
        shard: int | None = None,
        replace: bool = True,
    ) -> Job[None]: ...
    @overload
    async def schedule(
        self,
        data: P,
        /,
        *,
        at: datetime | None = None,
        after: timedelta | None = None,
        every: timedelta | None = None,
        key: str | None = None,
        guild_id: int | None = None,
        shard: int | None = None,
        replace: bool = True,
    ) -> Job[P]: ...
    async def schedule(
        self,
        data: P | None = None,
        /,
        *,
        at: datetime | None = None,
        after: timedelta | None = None,
        every: timedelta | None = None,
        key: str | None = None,
        guild_id: int | None = None,
        shard: int | None = None,
        replace: bool = True,
    ) -> Job[P] | Job[None]:
        """Schedules a run ``at`` a time or ``after`` a delay; with neither, as soon as possible.

        ``every`` repeats it at that interval until cancelled, skipping runs missed while the
        bot was down. ``key`` names the job so it can be found, replaced or cancelled later;
        scheduling a key that is already pending replaces that job, or with ``replace=False``
        keeps it and returns it unchanged.

        ``guild_id`` runs the job in the process that owns the guild's shard and lets it follow
        the guild through resharding. Without it, the job stays with this process's first shard.
        """
        return await self._require_scheduler().schedule(
            self, data, at=at, after=after, every=every, key=key, guild_id=guild_id, shard=shard, replace=replace
        )

    async def get(self, key: str) -> Job[P] | None:
        """The pending job with ``key``, if any."""
        scheduler = self._require_scheduler()
        found = await scheduler.find(self.name, key=key)
        return self._job(scheduler, found[0]) if found else None

    async def cancel(self, key: str) -> bool:
        """Cancels the pending job with ``key``. False if there is none."""
        job = await self.get(key)
        return job is not None and await job.cancel()

    async def pending(self, *, prefix: str | None = None) -> list[Job[P]]:
        """Pending jobs of this type, earliest first; with ``prefix``, only keys that start with it.

        Keys like ``f"{user_id}:{n}"`` make "this user's reminders" one call.
        """
        scheduler = self._require_scheduler()
        return [self._job(scheduler, stored) for stored in await scheduler.find(self.name, prefix=prefix)]

    def decode(self, raw: msgspec.Raw | bytes) -> P:
        if self._decoder is None:
            return msgspec.json.decode(raw, type=type(None))  # pyright: ignore[reportReturnType] - P is None here
        return self._decoder.decode(raw)

    @override
    async def run_stored(self, scheduler: Scheduler, stored: StoredJob) -> None:
        try:
            job = self._job(scheduler, stored)
        except (msgspec.ValidationError, msgspec.DecodeError) as e:
            raise PayloadError(str(e)) from e
        await self._call(job)

    @override
    def wrap(self, scheduler: Scheduler, stored: StoredJob) -> Job[object]:
        return Job(scheduler, stored, msgspec.json.decode(stored.data, type=object))

    def _job(self, scheduler: Scheduler, stored: StoredJob) -> Job[P]:
        return Job(scheduler, stored, self.decode(stored.data))

    def _require_scheduler(self) -> Scheduler:
        if self._scheduler is None:
            msg = f"job {self.name!r} is not registered with a scheduler; add its cog to the bot first"
            raise RuntimeError(msg)
        return self._scheduler

    @override
    def __repr__(self) -> str:
        return f"<JobType {self.name}>"


class JobDecorator(Protocol):
    @overload
    def __call__(self, fn: Callable[[], Awaitable[None]], /) -> JobType[None]: ...
    @overload
    def __call__[P](self, fn: Callable[[P], Awaitable[None]], /) -> JobType[P]: ...
    @overload
    def __call__[P](self, fn: Callable[[P, Job[P]], Awaitable[None]], /) -> JobType[P]: ...


class CogJobDecorator(Protocol):
    @overload
    def __call__[S](self, fn: Callable[[S], Awaitable[None]], /) -> CogJob[S, None]: ...
    @overload
    def __call__[S, P](self, fn: Callable[[S, P], Awaitable[None]], /) -> CogJob[S, P]: ...
    @overload
    def __call__[S, P](self, fn: Callable[[S, P, Job[P]], Awaitable[None]], /) -> CogJob[S, P]: ...


class _Signature:
    """How to call a job handler: whether it takes the payload and the job, and the payload's type."""

    __slots__: tuple[str, ...] = ("decoder", "takes_data", "takes_job")

    takes_data: bool
    takes_job: bool
    decoder: msgspec.json.Decoder[object] | None

    def __init__(self, fn: Callable[..., Awaitable[None]], *, method: bool) -> None:
        if not isinstance(fn, types.FunctionType):
            msg = f"jobs must be plain async functions, got {type(fn).__name__}"
            raise TypeError(msg)
        params = [p for p in parameters(fn) if p.kind == "positional" and not p.has_default]
        if method:
            params = params[1:]
        if len(params) > 2:  # noqa: PLR2004 - the payload and the job
            msg = f"job {fn.__name__} takes at most a payload and the job, got {len(params)} parameters"
            raise TypeError(msg)
        self.takes_data = len(params) >= 1
        self.takes_job = len(params) == 2  # noqa: PLR2004
        unannotated = not self.takes_data or params[0].name not in fn.__annotations__
        # A payload with no annotation decodes to plain JSON values.
        annotation = object if unannotated else params[0].annotation
        self.decoder = msgspec.json.Decoder(annotation) if self.takes_data else None

    def invoker[P](self, fn: Callable[..., Awaitable[None]], *bound: object) -> Callable[[Job[P]], Awaitable[None]]:
        takes_data, takes_job = self.takes_data, self.takes_job

        async def call(job: Job[P]) -> None:
            if takes_job:
                await fn(*bound, job.data, job)
            elif takes_data:
                await fn(*bound, job.data)
            else:
                await fn(*bound)

        return call


def make_job_type(
    fn: Callable[..., Awaitable[None]],
    *,
    name: str | None,
    retries: int,
    backoff: timedelta,
    max_lateness: timedelta | None,
) -> JobType[object]:
    sig = _Signature(fn, method=False)
    return JobType(
        name or getattr(fn, "__name__", "job"),
        sig.invoker(fn),
        sig.decoder,
        retries=retries,
        backoff=backoff,
        max_lateness=max_lateness,
    )


class CogJob[S, P]:
    """A job declared on a cog method. Accessed on an instance, it is that instance's :class:`JobType`."""

    __slots__: tuple[str, ...] = ("_bound", "_signature", "backoff", "callback", "max_lateness", "name", "retries")

    callback: Callable[..., Awaitable[None]]
    name: str | None
    retries: int
    backoff: timedelta
    max_lateness: timedelta | None
    _signature: _Signature
    _bound: WeakKeyDictionary[object, JobType[P]]

    def __init__(
        self,
        callback: Callable[..., Awaitable[None]],
        *,
        name: str | None,
        retries: int,
        backoff: timedelta,
        max_lateness: timedelta | None,
    ) -> None:
        self.callback = callback
        self.name = name
        self.retries = retries
        self.backoff = backoff
        self.max_lateness = max_lateness
        self._signature = _Signature(callback, method=True)
        self._bound = WeakKeyDictionary()

    @overload
    def __get__(self, instance: None, owner: type) -> CogJob[S, P]: ...
    @overload
    def __get__(self, instance: S, owner: type) -> JobType[P]: ...
    def __get__(self, instance: S | None, owner: type) -> CogJob[S, P] | JobType[P]:
        if instance is None:
            return self
        return self.bind(instance)

    def bind(self, instance: S) -> JobType[P]:
        bound = self._bound.get(instance)
        if bound is None:
            cog_name: object = getattr(instance, "qualified_name", type(instance).__name__)
            name = self.name or f"{cog_name}.{getattr(self.callback, '__name__', 'job')}"
            decoder: msgspec.json.Decoder[P] | None = self._signature.decoder  # pyright: ignore[reportAssignmentType] - built from P's annotation
            bound = JobType(
                name,
                self._signature.invoker(self.callback, instance),
                decoder,
                retries=self.retries,
                backoff=self.backoff,
                max_lateness=self.max_lateness,
            )
            self._bound[instance] = bound
        return bound


def job(
    name: str | None = None,
    *,
    retries: int = 0,
    backoff: timedelta = DEFAULT_BACKOFF,
    max_lateness: timedelta | None = None,
) -> CogJobDecorator:
    """Marks a cog method as a job type; see :meth:`luna.tasks.Scheduler.job` for the options.

    Its default name is ``"<cog name>.<method name>"``.
    """

    def decorator(fn: Callable[..., Awaitable[None]]) -> CogJob[object, object]:
        return CogJob(fn, name=name, retries=retries, backoff=backoff, max_lateness=max_lateness)

    return decorator  # pyright: ignore[reportReturnType] - the overloads narrow what the function returns
