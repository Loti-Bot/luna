"""Recurring tasks, run only while the bot is live."""

from __future__ import annotations

import asyncio
import contextlib
import logging
from collections.abc import Awaitable, Callable, Sequence
from datetime import UTC, datetime, time, timedelta
from typing import overload
from weakref import WeakKeyDictionary

__all__ = ("CogLoop", "Loop", "Schedule", "loop")

_log = logging.getLogger("luna.tasks")

type ErrorHandler = Callable[[Loop, Exception], None]


class Schedule:
    """When a loop runs: every ``interval`` seconds, or daily at each of ``times``."""

    __slots__: tuple[str, ...] = ("interval", "times")

    interval: float | None
    times: tuple[time, ...]

    def __init__(self, *, interval: float | None = None, times: Sequence[time] = ()) -> None:
        if (interval is None) == (not times):
            raise ValueError("give either an interval or times of day, not both")
        if interval is not None and interval <= 0:
            raise ValueError("the interval must be positive")
        self.interval = interval
        # Naive times are read as UTC, so a schedule means the same thing on every host.
        self.times = tuple(
            sorted(
                time_of_day if time_of_day.tzinfo is not None else time_of_day.replace(tzinfo=UTC)
                for time_of_day in times
            )
        )

    def next_time_of_day(self, after: datetime) -> datetime:
        """The first scheduled time strictly after ``after``."""
        candidates: list[datetime] = []
        for time_of_day in self.times:
            timezone = time_of_day.tzinfo or UTC
            today = after.astimezone(timezone).date()
            candidates.extend(
                datetime.combine(day, time_of_day.replace(tzinfo=None), tzinfo=timezone)
                for day in (today, today + timedelta(days=1))
            )

        return min(candidate for candidate in candidates if candidate > after)


class Loop:
    """A recurring task. Runs never overlap: slots missed while one overran are skipped.

    Every live cluster runs its own copy unless ``shard`` limits it to that shard's process.
    """

    __slots__: tuple[str, ...] = (
        "_callback",
        "_on_error",
        "_task",
        "count",
        "name",
        "now",
        "runs",
        "schedule",
        "shard",
    )

    name: str
    schedule: Schedule
    count: int | None
    now: bool
    shard: int | None
    runs: int
    _callback: Callable[[], Awaitable[None]]
    _on_error: ErrorHandler | None
    _task: asyncio.Task[None] | None

    def __init__(
        self,
        callback: Callable[[], Awaitable[None]],
        schedule: Schedule,
        *,
        name: str,
        count: int | None = None,
        now: bool = True,
        shard: int | None = None,
    ) -> None:
        if count is not None and count < 1:
            raise ValueError("count must be at least 1")
        self._callback = callback
        self.schedule = schedule
        self.name = name
        self.count = count
        self.now = now
        self.shard = shard
        self.runs = 0
        self._on_error = None
        self._task = None

    @property
    def is_running(self) -> bool:
        return self._task is not None and not self._task.done()

    def on_error(self, handler: ErrorHandler | None) -> None:
        """Replaces the default handler, which logs the exception."""
        self._on_error = handler

    def start(self) -> None:
        """Does nothing if the loop is already running."""
        if self.is_running:
            return
        self._task = asyncio.get_running_loop().create_task(self._run(), name=f"luna-loop-{self.name}")

    def cancel(self) -> None:
        """Cancels the loop, including a run in progress, without waiting for it."""
        task, self._task = self._task, None
        if task is not None:
            _ = task.cancel()

    async def stop(self) -> None:
        """Like :meth:`cancel`, then waits until the run in progress has unwound."""
        task = self._task
        self.cancel()
        if task is not None:
            with contextlib.suppress(asyncio.CancelledError):
                await task

    async def _run(self) -> None:
        interval = self.schedule.interval
        if interval is None:
            await self._run_daily()
        else:
            await self._run_every(interval)

    @property
    def _has_runs_left(self) -> bool:
        return self.count is None or self.runs < self.count

    async def _run_daily(self) -> None:
        last_slot = datetime.now(UTC)
        while self._has_runs_left:
            # Wall clock, recomputed every time so DST changes and clock jumps are honoured.
            # Searching from the last slot keeps a slightly early wake-up from running it twice.
            last_slot = self.schedule.next_time_of_day(max(datetime.now(UTC), last_slot))
            await asyncio.sleep(max(0.0, (last_slot - datetime.now(UTC)).total_seconds()))
            await self._run_once()

    async def _run_every(self, interval: float) -> None:
        clock = asyncio.get_running_loop()
        next_at = clock.time() if self.now else clock.time() + interval
        while self._has_runs_left:
            await asyncio.sleep(max(0.0, next_at - clock.time()))
            await self._run_once()

            # Fixed rate without drift; slots missed while a run overran are skipped.
            missed = max(0, int((clock.time() - next_at) // interval))
            next_at += interval * (missed + 1)

    async def _run_once(self) -> None:
        self.runs += 1
        try:
            await self._callback()
        except Exception as error:  # noqa: BLE001 - one failed run must not end the loop
            if self._on_error is not None:
                self._on_error(self, error)
            else:
                _log.exception("loop %s raised", self.name)


class CogLoop[S]:
    """A loop declared on a cog method. Accessed on an instance, it is that instance's :class:`Loop`."""

    __slots__: tuple[str, ...] = ("_bound", "callback", "count", "now", "schedule", "shard")

    callback: Callable[[S], Awaitable[None]]
    schedule: Schedule
    count: int | None
    now: bool
    shard: int | None
    _bound: WeakKeyDictionary[object, Loop]

    def __init__(
        self,
        callback: Callable[[S], Awaitable[None]],
        schedule: Schedule,
        *,
        count: int | None,
        now: bool,
        shard: int | None,
    ) -> None:
        self.callback = callback
        self.schedule = schedule
        self.count = count
        self.now = now
        self.shard = shard
        self._bound = WeakKeyDictionary()

    @overload
    def __get__(self, instance: None, owner: type) -> CogLoop[S]: ...
    @overload
    def __get__(self, instance: S, owner: type) -> Loop: ...
    def __get__(self, instance: S | None, owner: type) -> CogLoop[S] | Loop:
        if instance is None:
            return self
        return self.bind(instance)

    def bind(self, instance: S) -> Loop:
        bound = self._bound.get(instance)
        if bound is not None:
            return bound

        callback = self.callback

        async def run() -> None:
            await callback(instance)

        name = f"{type(instance).__name__}.{getattr(callback, '__name__', 'loop')}"
        bound = Loop(run, self.schedule, name=name, count=self.count, now=self.now, shard=self.shard)
        self._bound[instance] = bound
        return bound


def schedule_from(*, seconds: float, minutes: float, hours: float, at: time | Sequence[time] | None) -> Schedule:
    if at is not None:
        if seconds or minutes or hours:
            raise ValueError("give either an interval or time=, not both")
        return Schedule(times=[at] if isinstance(at, time) else at)
    return Schedule(interval=seconds + minutes * 60 + hours * 3600)


def loop[S](
    *,
    seconds: float = 0,
    minutes: float = 0,
    hours: float = 0,
    time: time | Sequence[time] | None = None,
    count: int | None = None,
    now: bool = True,
    shard: int | None = None,
) -> Callable[[Callable[[S], Awaitable[None]]], CogLoop[S]]:
    """Marks a cog method as a recurring task.

    ``now=False`` waits one interval before the first run; it has no effect with ``time=``.
    ``count`` stops the loop after that many runs.
    """
    schedule = schedule_from(seconds=seconds, minutes=minutes, hours=hours, at=time)

    def decorator(fn: Callable[[S], Awaitable[None]]) -> CogLoop[S]:
        return CogLoop(fn, schedule, count=count, now=now, shard=shard)

    return decorator
