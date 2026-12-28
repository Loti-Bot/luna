from __future__ import annotations

import asyncio
from dataclasses import dataclass, field
from types import SimpleNamespace
from typing import cast

from luna.cluster import worker
from luna.cluster.protocol import Ready


@dataclass
class Shards:
    statuses: list[str]

    def shards(self) -> list[SimpleNamespace]:
        return [SimpleNamespace(shard_id=shard_id, status=status) for shard_id, status in enumerate(self.statuses)]


@dataclass
class Channel:
    sent: list[object] = field(default_factory=list[object])

    def send(self, message: object) -> None:
        self.sent.append(message)


async def reported(statuses: list[str]) -> list[object]:
    channel = Channel()
    bot = cast("worker.WorkerBot", cast("object", SimpleNamespace(shards=Shards(statuses))))
    worker_channel = cast("worker.WorkerChannel", cast("object", channel))
    task = asyncio.create_task(worker._report_ready(bot, worker_channel))  # pyright: ignore[reportPrivateUsage]
    await asyncio.sleep(0.1)
    _ = task.cancel()
    return channel.sent


def test_ready_once_every_shard_is_connected() -> None:
    assert asyncio.run(reported(["ready", "resumed"])) == [Ready([0, 1])]


def test_a_shard_refused_by_the_daily_limit_does_not_hold_ready_back() -> None:
    assert asyncio.run(reported(["ready", "identify_refused"])) == [Ready([0, 1])]


def test_a_shard_still_connecting_holds_ready_back() -> None:
    assert asyncio.run(reported(["ready", "waiting_to_identify"])) == []
