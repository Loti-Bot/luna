from __future__ import annotations

import asyncio
import itertools
from datetime import UTC, datetime, time, timedelta, timezone

import pytest

from luna import Bot, Cog
from luna.tasks import Loop, Schedule, loop


def test_time_of_day_schedule_picks_the_next_slot() -> None:
    schedule = Schedule(times=[time(9, 0), time(21, 0)])
    morning = datetime(2026, 1, 1, 8, 0, tzinfo=UTC)
    assert schedule.next_time_of_day(morning) == datetime(2026, 1, 1, 9, 0, tzinfo=UTC)
    assert schedule.next_time_of_day(datetime(2026, 1, 1, 9, 0, tzinfo=UTC)) == datetime(2026, 1, 1, 21, 0, tzinfo=UTC)
    assert schedule.next_time_of_day(datetime(2026, 1, 1, 22, 0, tzinfo=UTC)) == datetime(2026, 1, 2, 9, 0, tzinfo=UTC)


def test_time_of_day_respects_the_time_zone() -> None:
    plus_two = timezone(timedelta(hours=2))
    schedule = Schedule(times=[time(9, 0, tzinfo=plus_two)])
    assert schedule.next_time_of_day(datetime(2026, 1, 1, 6, 0, tzinfo=UTC)) == datetime(2026, 1, 1, 7, 0, tzinfo=UTC)


def test_schedule_needs_exactly_one_kind() -> None:
    with pytest.raises(ValueError, match="either"):
        _ = Schedule()
    with pytest.raises(ValueError, match="either"):
        _ = loop(seconds=5, time=time(9, 0))


def test_loop_keeps_running_after_an_error_and_stops_at_count() -> None:
    calls: list[int] = []
    errors: list[Exception] = []

    async def tick() -> None:
        calls.append(len(calls))
        if len(calls) == 2:
            raise RuntimeError("boom")

    async def main() -> None:
        task = Loop(tick, Schedule(interval=0.01), name="tick", count=4)
        task.on_error(lambda _loop, error: errors.append(error))
        task.start()
        await asyncio.sleep(0.2)
        assert not task.is_running

    asyncio.run(main())
    assert calls == [0, 1, 2, 3]
    assert [str(error) for error in errors] == ["boom"]


def test_overrunning_loop_skips_missed_slots_instead_of_bursting() -> None:
    starts: list[float] = []

    async def slow() -> None:
        starts.append(asyncio.get_running_loop().time())
        await asyncio.sleep(0.05)

    async def main() -> None:
        task = Loop(slow, Schedule(interval=0.02), name="slow", count=3)
        task.start()
        await asyncio.sleep(0.4)

    asyncio.run(main())
    gaps = [current - previous for previous, current in itertools.pairwise(starts)]
    assert len(starts) == 3
    assert all(gap >= 0.05 for gap in gaps), "runs must not overlap or fire back to back"


def go_live(bot: Bot, *, live: bool) -> None:
    # Stands in for connect() and set_dispatch(), which need real shards.
    bot._set_live(live)  # pyright: ignore[reportPrivateUsage]


class Ticker(Cog[Bot]):
    ticks: int

    def __init__(self) -> None:
        self.ticks = 0

    @loop(seconds=0.01)
    async def tick(self) -> None:
        self.ticks += 1

    @loop(seconds=0.01, shard=5)
    async def elsewhere(self) -> None:
        raise AssertionError("shard 5 is not owned by this process")


def test_cog_loops_follow_the_cog_and_the_bot_being_live() -> None:
    async def main() -> None:
        bot = Bot("token")
        bot._shard_ids = [0]  # pyright: ignore[reportPrivateUsage]
        cog = Ticker()
        await bot.add_cog(cog)
        await asyncio.sleep(0.05)
        assert cog.ticks == 0, "loops wait until the bot is live"

        go_live(bot, live=True)
        await asyncio.sleep(0.05)
        assert cog.tick.is_running
        assert not cog.elsewhere.is_running
        assert cog.ticks > 0

        go_live(bot, live=False)
        await asyncio.sleep(0)
        assert not cog.tick.is_running

        go_live(bot, live=True)
        _ = await bot.remove_cog("Ticker")
        assert not cog.tick.is_running

    asyncio.run(main())


def test_bot_level_loop_decorator() -> None:
    async def main() -> None:
        bot = Bot("token")
        ran = asyncio.Event()

        @bot.loop(seconds=1, count=1)
        async def once() -> None:
            ran.set()

        go_live(bot, live=True)
        _ = await asyncio.wait_for(ran.wait(), 1)
        await bot.remove_loop(once)
        assert not once.is_running

    asyncio.run(main())
