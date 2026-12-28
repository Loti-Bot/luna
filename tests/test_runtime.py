from __future__ import annotations

import asyncio
import json
import math
import time
from collections.abc import Sequence
from pathlib import Path
from typing import cast, override

import msgspec
import pytest

from luna import Bot, Context
from luna._native import (
    Cache,
    SessionState,
    ShardManager,
    decode_snapshot,
    encode_snapshot,
    plan_clusters,
    save_snapshot,
    shard_for_guild,
)
from luna.cache import CachePolicy, Limit
from luna.cluster.protocol import Booted, Command, Frozen, Reply, Start, decode_supervisor, decode_worker, encode
from luna.commands import CheckFailure, CommandError
from luna.commands.params import member_from_cache
from luna.events import DISPATCH_EVENTS, MessageCreate
from luna.metrics import CallbackSink, PrometheusSink
from luna.metrics.base import Measurement
from luna.models import Application, User
from luna.runtime.config import SnapshotConfig
from luna.runtime.intents import Intents
from luna.runtime.watchdog import BlockReport, LoopWatchdog

GUILD = json.dumps(
    {
        "id": "100",
        "name": "Luna",
        "owner_id": "1",
        "member_count": 1,
        "channels": [{"id": "200", "type": 0, "name": "general"}],
        "roles": [{"id": "100", "name": "@everyone", "permissions": "3072"}],
        "members": [{"user": {"id": "2", "username": "m"}, "roles": []}],
    }
)


def blocking_handler() -> None:
    time.sleep(0.4)


def test_watchdog_names_the_blocking_line() -> None:
    reports: list[BlockReport] = []

    async def main() -> None:
        dog = LoopWatchdog(reports.append, threshold=0.1, interval=0.02)
        dog.start()
        await asyncio.sleep(0.05)
        blocking_handler()
        await asyncio.sleep(0.2)
        dog.stop()

    asyncio.run(main())
    assert len(reports) == 1
    report = reports[0]
    assert "test_runtime.py" in report.location
    assert "blocking_handler" in report.location
    assert 0.25 < report.duration < 0.6
    assert any("blocking_handler" in line for line in report.stack)


def test_prometheus_exposition_and_endpoint() -> None:
    sink = PrometheusSink(port=0)
    sink.increment("luna_events_total", labels={"event": 'MESSAGE"CREATE'})
    sink.gauge("luna_shard_latency_seconds", 0.05, {"shard": "0"})
    sink.observe("luna_handler_duration_seconds", 0.2)
    text = sink.render()
    assert 'luna_events_total{event="MESSAGE\\"CREATE"} 1.0' in text
    assert 'luna_handler_duration_seconds_bucket{le="0.25"} 1' in text
    assert 'luna_handler_duration_seconds_bucket{le="0.1"} 0' in text
    assert "luna_handler_duration_seconds_count 1" in text

    async def main() -> None:
        await sink.start()
        server = sink._server  # pyright: ignore[reportPrivateUsage]
        assert server is not None
        port: int = server.sockets[0].getsockname()[1]  # pyright: ignore[reportAny]
        reader, writer = await asyncio.open_connection("127.0.0.1", port)
        writer.write(b"GET /metrics HTTP/1.1\r\nHost: x\r\n\r\n")
        body = await reader.read()
        writer.close()
        await sink.close()
        assert b"200 OK" in body
        assert b"luna_shard_latency_seconds" in body

    asyncio.run(main())


def test_prometheus_label_order_shares_a_series_and_nan_skips_buckets() -> None:
    sink = PrometheusSink(port=0, buckets=(0.1, 1.0))
    sink.increment("luna_x_total", labels={"a": "1", "b": "2"})
    sink.increment("luna_x_total", labels={"b": "2", "a": "1"})
    sink.observe("luna_y_seconds", 0.5)
    sink.observe("luna_y_seconds", 0.1)
    sink.observe("luna_y_seconds", math.nan)
    text = sink.render()
    assert 'luna_x_total{a="1",b="2"} 2.0' in text
    assert 'luna_y_seconds_bucket{le="0.1"} 1' in text
    assert 'luna_y_seconds_bucket{le="1.0"} 2' in text
    assert 'luna_y_seconds_bucket{le="+Inf"} 3' in text


def test_prometheus_series_cap() -> None:
    sink = PrometheusSink(max_series=2)
    for index in range(10):
        sink.increment("x", labels={"i": str(index)})
    assert sink.render().count("x{") == 2


def test_callback_sink() -> None:
    seen: list[Measurement] = []
    sink = CallbackSink(seen.append)
    sink.event("command_used", {"command": "ban"}, distinct_id="1")
    assert seen[0].kind == "event"
    assert seen[0].properties == {"command": "ban"}


def test_cache_policy_snapshot_round_trip() -> None:
    cache = Cache(CachePolicy().to_native())
    cache.apply("GUILD_CREATE", GUILD)
    assert cache.member_permissions(100, 2, 200) == 3072
    session = SessionState(0, 1, "abc", "wss://gateway.discord.gg", 42)
    data = encode_snapshot(cache, [session], 1)

    restored = Cache(CachePolicy.minimal().to_native())
    info = decode_snapshot(data, restored)
    assert info.shard_count == 1
    assert info.sessions[0].sequence == 42
    guild = restored.guild(100)
    assert guild is not None
    assert guild.name == "Luna"
    assert restored.member(100, 2) is None, "minimal policy does not restore members"

    stale = decode_snapshot(data, Cache(CachePolicy().to_native()), max_session_age=-1)
    assert stale.sessions == [], "sessions past max_session_age are dropped"
    with pytest.raises(Exception, match="corrupt"):
        _ = decode_snapshot(data[:-1] + bytes([data[-1] ^ 0xFF]), restored)


def test_runtime_policy_change_evicts() -> None:
    cache = Cache(CachePolicy().to_native())
    cache.apply("GUILD_CREATE", GUILD)
    assert cache.stats()["members"].len == 1
    cache.set_policy(CachePolicy(members=Limit.off()).to_native())
    assert cache.stats()["members"].len == 0
    cache.evict_guild(100)
    assert cache.guild(100) is None
    assert cache.channel(200) is None


def test_events_decode_string_snowflakes() -> None:
    payload = b'{"id": "1", "channel_id": "2", "author": {"id": "3", "username": "u"}, "content": "hi"}'
    event = msgspec.json.decode(payload, type=DISPATCH_EVENTS["MESSAGE_CREATE"], strict=False)
    assert isinstance(event, MessageCreate)
    assert event.author.id == 3


def test_cluster_planning_and_protocol() -> None:
    assert plan_clusters(32, 2, 16) == [list(range(16)), list(range(16, 32))]
    assert shard_for_guild(41771983423143937, 1) == 0
    assert decode_worker(encode(Booted(pid=5))) == Booted(pid=5)
    assert decode_worker(encode(Frozen(sessions=["{}"]))) == Frozen(sessions=["{}"])
    assert decode_supervisor(encode(Start(dispatch=False))) == Start(dispatch=False)
    assert decode_supervisor(encode(Command(1, "reload", ["music"]))) == Command(1, "reload", ["music"])
    assert decode_worker(encode(Reply(1, ok=False, text="no cog"))) == Reply(1, ok=False, text="no cog")
    with pytest.raises(msgspec.ValidationError):
        _ = decode_supervisor(b'{"type": "rm -rf"}')


def test_application_owner_ids() -> None:
    solo = msgspec.json.decode(b'{"id": "1", "owner": {"id": "7", "username": "vael"}}', type=Application, strict=False)
    assert solo.owner_ids == frozenset({7})
    team = b"""{"id": "1", "owner": {"id": "99"}, "team": {"id": "3", "owner_user_id": "7", "members": [
        {"user": {"id": "8"}, "membership_state": 2}, {"user": {"id": "9"}, "membership_state": 1}]}}"""
    assert msgspec.json.decode(team, type=Application, strict=False).owner_ids == frozenset({7, 8})
    assert Application(id=1).owner_ids == frozenset()


def test_intents() -> None:
    assert Intents.GUILDS | Intents.GUILD_MESSAGES == 513
    assert Intents.MESSAGE_CONTENT not in Intents.default()
    assert Intents.MESSAGE_CONTENT in Intents.privileged()


def test_global_checks_run_before_every_command() -> None:
    ran: list[str] = []
    failures: list[CommandError] = []

    class Checked(Bot):
        @override
        async def on_command_error(self, ctx: Context[Bot], error: CommandError) -> None:
            del ctx
            failures.append(error)

    bot = Checked("token", prefix="!")

    @bot.command()
    async def hello(ctx: Context[Bot]) -> None:
        del ctx
        ran.append("hello")

    allowed = {"open": True}
    bot.add_check(lambda ctx: allowed["open"] and ctx.channel_id == 2)
    message = MessageCreate(id=1, channel_id=2, author=User(id=3, username="ann"), content="!hello")

    asyncio.run(bot.process_message(message))
    assert ran == ["hello"]
    allowed["open"] = False
    asyncio.run(bot.process_message(message))
    assert ran == ["hello"]
    assert isinstance(failures[0], CheckFailure)


def test_prefixes_match_longest_first_and_follow_changes() -> None:
    seen: list[tuple[str, str]] = []
    bot = Bot("token", prefix=["!", "!!"])
    bot.mention_prefix = False

    @bot.command()
    async def hi(ctx: Context[Bot]) -> None:
        seen.append((ctx.prefix or "", ctx.invoked_with))

    def say(content: str) -> None:
        message = MessageCreate(id=1, channel_id=2, author=User(id=3, username="a"), content=content)
        asyncio.run(bot.process_message(message))

    say("!!hi")
    say("?hi")
    bot._prefix = "?"  # pyright: ignore[reportPrivateUsage]
    say("?hi")
    say("!hi")
    assert seen == [("!!", "hi"), ("?", "hi")]


def test_overridden_get_prefixes_is_asked_every_message() -> None:
    seen: list[str] = []
    calls: list[str] = []

    class PerGuild(Bot):
        @override
        async def get_prefixes(self, message: MessageCreate) -> list[str]:
            calls.append(message.content)
            return ["$"] if message.channel_id == 2 else ["%"]

    bot = PerGuild("token", prefix="!")

    @bot.command()
    async def hi(ctx: Context[Bot]) -> None:
        seen.append(ctx.prefix or "")

    for channel, content in ((2, "$hi"), (5, "%hi"), (5, "$hi")):
        message = MessageCreate(id=1, channel_id=channel, author=User(id=3, username="a"), content=content)
        asyncio.run(bot.process_message(message))
    assert seen == ["$", "%"]
    assert len(calls) == 3


class RecordingShards:
    """Stands in for the native ShardManager where only the filter and counters matter."""

    def __init__(self) -> None:
        self.filters: list[tuple[list[str] | None, bool] | None] = []
        self.counts: list[tuple[str, int, int]] = []

    def set_event_names(self, names: Sequence[str] | None) -> None:
        del names

    def set_message_filter(self, prefixes: Sequence[str] | None, *, mention: bool) -> None:
        self.filters.append((None if prefixes is None else list(prefixes), mention))

    def clear_message_filter(self) -> None:
        self.filters.append(None)

    def event_counts(self) -> list[tuple[str, int, int]]:
        return self.counts

    def shards(self) -> list[object]:
        return []


def attach(bot: Bot) -> RecordingShards:
    shards = RecordingShards()
    bot._manager = cast("ShardManager", cast("object", shards))  # pyright: ignore[reportPrivateUsage]
    bot._update_event_filter()  # pyright: ignore[reportPrivateUsage]
    return shards


def test_message_filter_follows_prefixes_and_listeners() -> None:
    bot = Bot("token", prefix=["!", "?"])
    shards = attach(bot)
    assert shards.filters[-1] == (["!", "?"], True)
    bot.mention_prefix = False
    assert shards.filters[-1] == (["!", "?"], False)

    async def on_message(event: MessageCreate) -> None:
        del event

    _ = bot.listen(MessageCreate)(on_message)
    assert shards.filters[-1] is None


def test_message_filter_defers_to_python_for_custom_prefix_logic() -> None:
    async def resolve(bot: Bot, message: MessageCreate) -> Sequence[str]:
        del bot, message
        return ["!"]

    assert attach(Bot("token", prefix=resolve)).filters[-1] == (None, True)

    class Overridden(Bot):
        @override
        async def get_prefixes(self, message: MessageCreate) -> list[str]:
            del message
            return ["$"]

    assert attach(Overridden("token", prefix="!")).filters[-1] == (None, True)

    class Custom(Bot):
        @override
        async def process_message(self, message: MessageCreate) -> None:
            del message

    assert attach(Custom("token", prefix="!")).filters[-1] is None


def test_gateway_event_counts_are_reported_as_deltas() -> None:
    seen: list[Measurement] = []
    bot = Bot("token", metrics=CallbackSink(seen.append))
    shards = attach(bot)

    def events() -> list[tuple[str, float]]:
        counts = [
            (measurement.name, measurement.value)
            for measurement in seen
            if measurement.name.startswith("luna_gateway_events")
        ]
        seen.clear()
        return counts

    shards.counts = [("MESSAGE_CREATE", 10, 2)]
    bot.collect_stats()
    assert events() == [("luna_gateway_events_total", 10), ("luna_gateway_events_forwarded_total", 2)]
    shards.counts = [("MESSAGE_CREATE", 15, 2)]
    bot.collect_stats()
    assert events() == [("luna_gateway_events_total", 5), ("luna_gateway_events_forwarded_total", 0)]


def test_a_snapshot_from_another_shard_count_leaves_nothing_behind(tmp_path: Path) -> None:
    path = tmp_path / "cluster-0.snap"

    async def restored(shard_count: int) -> tuple[Bot, list[SessionState]]:
        bot = Bot("token", snapshot=SnapshotConfig(path=path))
        bot._shard_count = shard_count  # pyright: ignore[reportPrivateUsage]
        bot._shard_ids = list(range(shard_count))  # pyright: ignore[reportPrivateUsage]
        return bot, await bot.restore_snapshot()

    async def main() -> None:
        cache = Cache(CachePolicy().to_native())
        cache.apply("GUILD_CREATE", GUILD)
        _ = await save_snapshot(path, cache, [SessionState(0, 1, "abc", "wss://gateway.discord.gg", 42)], 1)

        same, sessions = await restored(1)
        assert same.cache.guild(100) is not None
        assert len(sessions) == 1

        resharded, sessions = await restored(2)
        assert resharded.cache.guild(100) is None, "guilds from the old layout must not linger"
        assert sessions == []

    asyncio.run(main())


def test_members_from_the_cache_know_their_guild() -> None:
    cache = Cache(CachePolicy().to_native())
    cache.apply("GUILD_CREATE", GUILD)
    cached = cache.member(100, 2)
    assert cached is not None
    assert member_from_cache(cached, None).guild_id == 100
