from __future__ import annotations

import asyncio
from collections.abc import Callable
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import cast

import msgspec
import pytest

from luna import Bot, Cog
from luna._native import RedisStore as RedisConnection
from luna.errors import LunaError
from luna.tasks import FileStore, Job, JobStore, MemoryStore, RedisStore, Scheduler, job

FAST = timedelta(milliseconds=10)


class Reminder(msgspec.Struct):
    channel_id: int
    text: str


async def until(condition: Callable[[], bool]) -> None:
    async with asyncio.timeout(2):
        while not condition():  # noqa: ASYNC110 - polls state that several tasks change
            await asyncio.sleep(0.005)


def test_handler_receives_its_typed_payload_and_the_job() -> None:
    async def main() -> None:
        scheduler = Scheduler()
        seen: list[tuple[Reminder, str | None]] = []

        @scheduler.job()
        async def remind(reminder: Reminder, job: Job[Reminder]) -> None:
            seen.append((reminder, job.key))

        scheduler.start()
        scheduled = await remind.schedule(Reminder(1, "stretch"), after=FAST, key="u1")
        assert scheduled.data == Reminder(1, "stretch")
        await until(lambda: bool(seen))
        assert seen == [(Reminder(1, "stretch"), "u1")]
        assert await remind.get("u1") is None, "a finished one-off job is removed"
        await scheduler.stop()

    asyncio.run(main())


def test_payload_is_checked_when_scheduling_not_when_running() -> None:
    async def main() -> None:
        scheduler = Scheduler()

        @scheduler.job()
        async def remind(reminder: Reminder) -> None:
            del reminder

        scheduler.start()
        with pytest.raises(msgspec.ValidationError):
            _ = await remind.schedule(cast("Reminder", cast("object", {"channel_id": "nope", "text": 1})))
        await scheduler.stop()

    asyncio.run(main())


def test_jobs_without_payload() -> None:
    async def main() -> None:
        scheduler = Scheduler()
        ran = asyncio.Event()

        @scheduler.job(name="cleanup")
        async def cleanup() -> None:
            ran.set()

        scheduler.start()
        scheduled = await cleanup.schedule()
        assert scheduled.data is None
        _ = await asyncio.wait_for(ran.wait(), 1)
        await scheduler.stop()

    asyncio.run(main())


def test_keys_replace_find_and_cancel() -> None:
    async def main() -> None:
        scheduler = Scheduler()

        @scheduler.job()
        async def remind(reminder: Reminder) -> None:
            raise AssertionError(reminder)

        scheduler.start()
        later = timedelta(hours=1)
        first = await remind.schedule(Reminder(1, "a"), after=later, key="7:1")
        replaced = await remind.schedule(Reminder(1, "b"), after=later, key="7:1")
        kept = await remind.schedule(Reminder(1, "c"), after=later, key="7:1", replace=False)
        _ = await remind.schedule(Reminder(2, "d"), after=later, key="7:2")
        _ = await remind.schedule(Reminder(3, "e"), after=later, key="8:1")

        assert await scheduler.get(first.id) is None
        assert kept.id == replaced.id
        assert kept.data.text == "b"
        assert [pending.data.text for pending in await remind.pending(prefix="7:")] == ["b", "d"]
        assert await remind.cancel("7:2")
        assert not await remind.cancel("7:2")
        assert [pending.key for pending in await remind.pending()] == ["7:1", "8:1"]
        await scheduler.stop()

    asyncio.run(main())


def test_failed_runs_are_retried_then_reported() -> None:
    async def main() -> None:
        scheduler = Scheduler()
        attempts: list[int] = []
        failures: list[tuple[str, str]] = []
        scheduler.on_error(lambda failed, error: failures.append((failed.name, str(error))))

        @scheduler.job(retries=2, backoff=FAST)
        async def flaky(succeeds_at: int, job: Job[int]) -> None:
            attempts.append(job.attempt)
            if job.attempt < succeeds_at:
                raise RuntimeError("not yet")

        @scheduler.job(retries=1, backoff=FAST)
        async def broken() -> None:
            raise RuntimeError("always")

        scheduler.start()
        _ = await flaky.schedule(2)
        _ = await broken.schedule()
        await until(lambda: attempts == [0, 1, 2] and bool(failures))
        assert failures == [("broken", "always")]
        await scheduler.stop()

    asyncio.run(main())


def test_repeating_jobs_skip_missed_slots() -> None:
    async def main() -> None:
        store = MemoryStore()
        scheduler = Scheduler(store)
        runs: list[datetime] = []

        @scheduler.job()
        async def tick(nothing: None, job: Job[None]) -> None:
            del nothing
            runs.append(job.run_at)

        scheduler.start()
        started = datetime.now(UTC) - timedelta(seconds=10)
        scheduled = await tick.schedule(None, at=started, every=timedelta(seconds=1))
        await until(lambda: bool(runs))
        await asyncio.sleep(0.05)
        assert len(runs) == 1, "ten missed slots run once, not ten times"
        assert (await scheduler.get(scheduled.id)) is not None
        next_run_at = (await store.find("tick"))[0].run_at
        assert datetime.now(UTC).timestamp() < next_run_at <= datetime.now(UTC).timestamp() + 1
        assert await scheduled.cancel()
        await scheduler.stop()

    asyncio.run(main())


def test_max_lateness_drops_stale_runs() -> None:
    async def main() -> None:
        scheduler = Scheduler()
        ran: list[int] = []

        @scheduler.job(max_lateness=timedelta(minutes=1))
        async def giveaway(number: int) -> None:
            ran.append(number)

        scheduler.start()
        _ = await giveaway.schedule(1, at=datetime.now(UTC) - timedelta(hours=1))
        _ = await giveaway.schedule(2, at=datetime.now(UTC) - timedelta(seconds=1))
        await until(lambda: ran == [2])
        await until(lambda: not scheduler._running)  # pyright: ignore[reportPrivateUsage]
        assert await giveaway.pending() == []
        await scheduler.stop()

    asyncio.run(main())


def test_jobs_of_an_unregistered_type_wait_for_it() -> None:
    async def main() -> None:
        scheduler = Scheduler()
        ran = asyncio.Event()

        @scheduler.job(name="ping")
        async def first(number: int) -> None:
            del number

        scheduler.start()
        scheduler.unregister(first)
        _ = await first.schedule(1)
        await asyncio.sleep(0.05)
        assert len(await scheduler.find("ping")) == 1

        @scheduler.job(name="ping")
        async def second(number: int) -> None:
            del number
            ran.set()

        _ = await asyncio.wait_for(ran.wait(), 1)
        await scheduler.stop()

    asyncio.run(main())


def test_scheduling_needs_a_started_scheduler_and_an_owned_shard() -> None:
    async def main() -> None:
        scheduler = Scheduler(shards=lambda: ([0, 1], 4))

        @scheduler.job()
        async def remind(reminder: Reminder) -> None:
            del reminder

        with pytest.raises(LunaError, match="live"):
            _ = await remind.schedule(Reminder(1, "x"))
        scheduler.start()
        on_shard_3 = 3 << 22
        with pytest.raises(LunaError, match="another process"):
            _ = await remind.schedule(Reminder(1, "x"), guild_id=on_shard_3)
        assert (await remind.schedule(Reminder(1, "x"), guild_id=1 << 22)).shard == 1
        assert (await remind.schedule(Reminder(1, "x"))).shard == 0
        await scheduler.stop()

    asyncio.run(main())


async def _schedule_and_stop(store: JobStore, shards: tuple[list[int], int], guilds: list[int]) -> None:
    scheduler = Scheduler(store, shards=lambda: shards)

    @scheduler.job()
    async def remind(reminder: Reminder) -> None:
        del reminder

    scheduler.start()
    for guild_id in guilds:
        _ = await remind.schedule(
            Reminder(guild_id, "later"), after=timedelta(hours=1), guild_id=guild_id, key=str(guild_id)
        )
    _ = await remind.schedule(Reminder(0, "dm"), after=timedelta(hours=1), key="dm")
    await scheduler.stop()


async def _pending_keys(store: JobStore, shards: tuple[list[int], int]) -> list[str | None]:
    scheduler = Scheduler(store, shards=lambda: shards)

    @scheduler.job()
    async def remind(reminder: Reminder) -> None:
        del reminder

    scheduler.start()
    keys = sorted((pending.key for pending in await remind.pending()), key=str)
    await scheduler.stop()
    return keys


def test_file_store_survives_restarts_and_resharding(tmp_path: Path) -> None:
    guilds = [shard << 22 for shard in range(4)]

    async def main() -> None:
        await _schedule_and_stop(FileStore(tmp_path), ([0, 1, 2, 3], 4), guilds)
        assert sorted(path.name for path in (tmp_path / "4").iterdir()) == ["0.json", "1.json", "2.json", "3.json"]
        assert await _pending_keys(FileStore(tmp_path), ([0, 1, 2, 3], 4)) == [
            "0",
            "12582912",
            "4194304",
            "8388608",
            "dm",
        ]

        # Two processes after resharding to 2: guilds follow their new shard, the DM job keeps shard 0.
        first = await _pending_keys(FileStore(tmp_path), ([0], 2))
        second = await _pending_keys(FileStore(tmp_path), ([1], 2))
        assert first == ["0", "8388608", "dm"]
        assert second == ["12582912", "4194304"]

    asyncio.run(main())


class FakeRedis:
    data: dict[str, bytes]

    def __init__(self) -> None:
        self.data = {}

    async def put_bytes(self, name: str, value: bytes, ttl: float | None = None) -> None:
        del ttl
        self.data[name] = value

    async def get_bytes(self, name: str) -> bytes | None:
        return self.data.get(name)


def redis_store(fake: FakeRedis) -> RedisStore:
    store = RedisStore()
    store.attach(cast("RedisConnection", cast("object", fake)))
    return store


def test_redis_store_survives_restarts_and_resharding() -> None:
    fake = FakeRedis()

    async def main() -> None:
        await _schedule_and_stop(redis_store(fake), ([0, 1], 2), [0, 1 << 22])
        assert sorted(fake.data) == ["jobs:2:0", "jobs:2:1", "jobs:layouts"]
        assert await _pending_keys(redis_store(fake), ([0, 1], 2)) == ["0", "4194304", "dm"]
        assert await _pending_keys(redis_store(fake), ([0], 1)) == ["0", "4194304", "dm"]
        assert fake.data["jobs:layouts"] == b"[1,2]"

    asyncio.run(main())


def test_redis_store_needs_a_connection() -> None:
    async def main() -> None:
        with pytest.raises(LunaError, match="redis_url"):
            await RedisStore().open([0], 1)

    asyncio.run(main())


class Reminders(Cog[Bot]):
    sent: list[str]

    def __init__(self) -> None:
        self.sent = []

    @job(retries=1, backoff=FAST)
    async def remind(self, reminder: Reminder) -> None:
        self.sent.append(reminder.text)


def test_cog_jobs_follow_the_cog_and_the_bot_being_live() -> None:
    async def main() -> None:
        bot = Bot("token")
        bot._shard_ids = [0]  # pyright: ignore[reportPrivateUsage]
        bot._shard_count = 1  # pyright: ignore[reportPrivateUsage]
        cog = Reminders()
        await bot.add_cog(cog)
        assert cog.remind.name == "Reminders.remind"
        assert "Reminders.remind" in bot.scheduler.job_types
        with pytest.raises(LunaError, match="live"):
            _ = await cog.remind.schedule(Reminder(1, "too early"))

        bot._set_live(live=True)  # pyright: ignore[reportPrivateUsage]
        _ = await cog.remind.schedule(Reminder(1, "hello"))
        await until(lambda: cog.sent == ["hello"])

        _ = await bot.remove_cog("Reminders")
        assert "Reminders.remind" not in bot.scheduler.job_types
        await bot._stop_loops()  # pyright: ignore[reportPrivateUsage]
        assert not bot.scheduler.is_running

    asyncio.run(main())
