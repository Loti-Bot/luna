"""Bot behaviour that needs no gateway: login, command sync, message and interaction routing,
extensions, snapshots and stats. Runs against the loopback fake Discord.

test_runtime.py covers the watchdog, global checks and the gateway message filter; this file
does not repeat those.
"""

from __future__ import annotations

import asyncio
import json
import logging
import sys
from collections.abc import Callable
from pathlib import Path
from typing import Annotated, override

import msgspec
import pytest

from luna import Bot
from luna.commands import Choice, Context, Option
from luna.errors import LunaError
from luna.events import MessageCreate
from luna.metrics import CallbackSink
from luna.metrics.base import Measurement
from luna.models import Interaction, InteractionData, InteractionOption, User
from luna.runtime import RestConfig, SnapshotConfig
from luna.runtime.bot import _ranges  # pyright: ignore[reportPrivateUsage]
from tests.fakes import FakeDiscord, Reply

APP_ID = 10
BOT_ID = 900000000000000001
OWNER = 11
CHANNEL = 400000000000000001

APPLICATION = json.dumps({"id": str(APP_ID), "name": "app", "owner": {"id": str(OWNER), "username": "o"}}).encode()
GATEWAY = json.dumps(
    {
        "url": "wss://gateway.discord.gg",
        "shards": 2,
        "session_start_limit": {"total": 1000, "remaining": 999, "reset_after": 0, "max_concurrency": 1},
    }
).encode()

SENT = json.dumps({"id": "1", "channel_id": str(CHANNEL), "author": {"id": str(BOT_ID)}}).encode()

type Handler = Callable[[str, str], Reply]


def discord(extra: Handler | None = None) -> Handler:
    """Answers login requests and defers everything else to ``extra``."""

    def handler(method: str, path: str) -> Reply:
        if path.endswith("/applications/@me"):
            return 200, {}, APPLICATION
        if path.endswith("/gateway/bot"):
            return 200, {}, GATEWAY
        if extra is not None:
            return extra(method, path)
        if path.endswith("/messages"):
            return 200, {}, SENT
        return 200, {}, b"{}"

    return handler


def make_bot(fake: FakeDiscord, cls: type[Bot] = Bot, **kwargs: object) -> Bot:
    return cls("token", rest=RestConfig(base_url=fake.base_url, max_retries=0), **kwargs)  # pyright: ignore[reportArgumentType]


def paths(fake: FakeDiscord) -> list[tuple[str, str]]:
    return [(method, path.removeprefix("/api/v10")) for method, path, _ in fake.requests]


def test_state_that_needs_login_or_shards_explains_itself() -> None:
    bot = Bot("token")
    with pytest.raises(LunaError, match="after prepare"):
        _ = bot.application_id
    with pytest.raises(LunaError, match="after connect"):
        _ = bot.shards
    assert bot.shard_ids == []
    assert bot.shard_count == 0


def test_prepare_logs_in_resolves_owners_and_shards(monkeypatch: pytest.MonkeyPatch) -> None:
    hooks: list[str] = []

    class Hooked(Bot):
        @override
        async def setup_hook(self) -> None:
            hooks.append("setup")

    monkeypatch.setenv("LUNA_SHARD_IDS", "1,0,1")

    async def main() -> Bot:
        async with FakeDiscord(discord()) as fake:
            bot = make_bot(fake, Hooked)
            await bot.prepare()
            return bot

    bot = asyncio.run(main())
    assert bot.application_id == APP_ID
    assert bot.owner_ids == frozenset({OWNER})
    assert bot.is_owner(OWNER)
    assert bot.shard_count == 2
    assert bot.shard_ids == [0, 1], "duplicates removed and sorted"
    assert hooks == ["setup"]


def test_explicit_owners_are_kept() -> None:
    async def main() -> Bot:
        async with FakeDiscord(discord()) as fake:
            bot = make_bot(fake, owner_ids=[5])
            await bot.prepare()
            return bot

    assert asyncio.run(main()).owner_ids == frozenset({5})


def test_sync_uploads_only_scopes_that_changed() -> None:
    remote: dict[str, bytes] = {}

    def commands(method: str, path: str) -> Reply:
        if method == "GET":
            # The list is fetched with its localizations; the query does not change which list it is.
            return 200, {}, remote.get(path.partition("?")[0], b"[]")
        return 200, {}, b"[]"

    async def main() -> list[list[tuple[str, str]]]:
        async with FakeDiscord(discord(commands)) as fake:
            bot = make_bot(fake)

            @bot.slash_command(description="Pong")
            async def ping(ctx: Context[Bot]) -> None:
                del ctx

            await bot.prepare()
            start = len(fake.requests)
            await bot.sync_commands()
            first = paths(fake)[start:]
            # Discord now has what was uploaded.
            remote[f"/api/v10/applications/{APP_ID}/commands"] = fake.bodies[-1]
            start = len(fake.requests)
            await bot.sync_commands()
            return [first, paths(fake)[start:]]

    first, second = asyncio.run(main())
    listed = f"/applications/{APP_ID}/commands?with_localizations=true"
    assert first == [("GET", listed), ("PUT", f"/applications/{APP_ID}/commands")]
    assert second == [("GET", listed)]


def message(content: str, *, author: User | None = None, webhook_id: int | None = None) -> MessageCreate:
    return MessageCreate(
        id=1,
        channel_id=CHANNEL,
        author=author or User(id=3, username="ann"),
        content=content,
        webhook_id=webhook_id,
    )


def test_prefixes_match_longest_first_and_skip_bots_and_webhooks() -> None:
    ran: list[str] = []
    bot = Bot("token", prefix=["!", "!!"])

    @bot.command()
    async def hello(ctx: Context[Bot]) -> None:
        ran.append(ctx.prefix)

    async def main() -> None:
        await bot.process_message(message("!!hello"))
        await bot.process_message(message("!hello"))
        await bot.process_message(message("?hello"))
        await bot.process_message(message("!nothing"))
        await bot.process_message(message("!hello", author=User(id=4, username="b", bot=True)))
        await bot.process_message(message("!hello", webhook_id=9))
        await bot.process_message(message(""))

    asyncio.run(main())
    assert ran == ["!!", "!"]


def test_mention_prefix_follows_the_cached_bot_user() -> None:
    ran: list[str] = []

    async def main() -> None:
        async with FakeDiscord(discord()) as fake:
            bot = make_bot(fake)

            @bot.command()
            async def hello(ctx: Context[Bot]) -> None:
                ran.append(ctx.prefix)

            await bot.prepare()
            await bot.process_message(message(f"<@{BOT_ID}> hello"))
            bot.cache.apply("READY", json.dumps({"user": {"id": str(BOT_ID), "username": "bot"}, "guilds": []}))
            await bot.process_message(message(f"<@{BOT_ID}> hello"))
            await bot.process_message(message(f"<@!{BOT_ID}> hello"))
            bot.mention_prefix = False
            await bot.process_message(message(f"<@{BOT_ID}> hello"))

    asyncio.run(main())
    assert ran == [f"<@{BOT_ID}> ", f"<@!{BOT_ID}> "]


def test_prefix_resolvers_run_per_message() -> None:
    ran: list[str] = []

    async def per_channel(bot: Bot, msg: MessageCreate) -> list[str]:
        del bot
        return ["?"] if msg.channel_id == CHANNEL else ["!"]

    bot = Bot("token", prefix=per_channel, mention_prefix=False)

    @bot.command()
    async def hello(ctx: Context[Bot]) -> None:
        ran.append(ctx.prefix)

    asyncio.run(bot.process_message(message("?hello")))
    asyncio.run(bot.process_message(message("!hello")))
    assert ran == ["?"]


def test_command_errors_are_reported_to_the_user_and_crashes_are_logged(caplog: pytest.LogCaptureFixture) -> None:
    async def main() -> list[bytes]:
        async with FakeDiscord(discord()) as fake:
            bot = make_bot(fake, prefix="!")

            @bot.command()
            async def add(ctx: Context[Bot], a: int) -> None:
                del ctx, a

            @bot.command()
            async def boom(ctx: Context[Bot]) -> None:
                del ctx
                raise RuntimeError("kaput")

            with caplog.at_level(logging.ERROR, logger="luna"):
                await bot.process_message(message("!add x"))
                await bot.process_message(message("!boom"))
            return fake.bodies

    bodies = asyncio.run(main())
    assert len(bodies) == 1, "only the bad argument is answered; the crash is logged"
    assert b"is not a whole number" in bodies[0]
    assert "command boom raised" in caplog.text


def test_commands_are_metered_when_a_sink_is_set() -> None:
    seen: list[Measurement] = []
    bot = Bot("token", prefix="!", metrics=CallbackSink(seen.append))

    @bot.command()
    async def hello(ctx: Context[Bot]) -> None:
        del ctx

    asyncio.run(bot.process_message(message("!hello")))
    assert [(m.kind, m.name) for m in seen] == [
        ("increment", "luna_command_invocations_total"),
        ("observe", "luna_command_duration_seconds"),
        ("event", "command_used"),
    ]
    assert seen[0].labels == {"command": "hello", "kind": "prefix"}
    assert seen[2].distinct_id == "3"


def autocomplete(value: str) -> Interaction:
    return Interaction(
        id=5,
        application_id=APP_ID,
        type=Interaction.AUTOCOMPLETE,
        token="tok",
        channel_id=CHANNEL,
        user=User(id=3, username="ann"),
        data=InteractionData(
            name="pick",
            type=1,
            options=[InteractionOption(name="item", type=3, value=value, focused=True)],
        ),
    )


class _Choice(msgspec.Struct):
    name: str
    value: str


class _Data(msgspec.Struct):
    choices: list[_Choice]


class _Response(msgspec.Struct):
    type: int
    data: _Data


def test_autocomplete_answers_with_at_most_25_choices_and_survives_a_broken_completer(
    caplog: pytest.LogCaptureFixture,
) -> None:
    async def main() -> list[_Response]:
        async with FakeDiscord(discord(lambda _m, _p: (204, {}, b""))) as fake:
            bot = make_bot(fake)

            @bot.slash_command(description="Pick")
            async def pick(ctx: Context[Bot], item: Annotated[str, Option(description="Item")]) -> None:
                del ctx, item

            @pick.autocomplete("item")
            async def items(ctx: Context[Bot], current: str) -> list[Choice]:
                del ctx
                if current == "fail":
                    raise RuntimeError("completer broke")
                return [Choice(current * 101, str(i)) for i in range(30)]

            with caplog.at_level(logging.ERROR, logger="luna"):
                await bot.process_interaction(autocomplete("a"))
                await bot.process_interaction(autocomplete("fail"))
            assert all(path.startswith("/api/v10/interactions/5/tok/callback") for _, path, _ in fake.requests)
            return [msgspec.json.decode(b, type=_Response) for b in fake.bodies]

    full, empty = asyncio.run(main())
    assert full.type == 8
    assert len(full.data.choices) == 25
    assert len(full.data.choices[0].name) == 100
    assert empty.data.choices == []
    assert "autocomplete for pick item raised" in caplog.text


def test_interactions_without_data_or_of_other_types_are_ignored() -> None:
    bot = Bot("token")
    user = User(id=3, username="ann")

    async def main() -> None:
        await bot.process_interaction(Interaction(id=1, application_id=1, type=2, token="t", user=user))
        await bot.process_interaction(
            Interaction(id=1, application_id=1, type=1, token="t", channel_id=1, user=user, data=InteractionData())
        )
        await bot.process_interaction(
            Interaction(
                id=1, application_id=1, type=2, token="t", channel_id=1, user=user, data=InteractionData(name="none")
            )
        )

    asyncio.run(main())


EXTENSION = """
from luna.commands import Cog, Context, command


class Greeter(Cog):
    @command()
    async def greet(self, ctx: Context) -> None:
        del ctx


async def setup(bot) -> None:
    await bot.add_cog(Greeter())


async def teardown(bot) -> None:
    bot.torn_down = getattr(bot, "torn_down", 0) + 1
"""


def test_extensions_load_unload_and_reload(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    _ = (tmp_path / "luna_test_ext.py").write_text(EXTENSION)
    _ = (tmp_path / "luna_test_no_setup.py").write_text("X = 1\n")
    monkeypatch.setattr(sys, "path", [str(tmp_path), *sys.path])
    bot = Bot("token", prefix="!")

    async def main() -> None:
        await bot.load_extension("luna_test_ext")
        assert "Greeter" in bot.cogs
        assert set(bot.extensions) == {"luna_test_ext"}
        with pytest.raises(LunaError, match="already loaded"):
            await bot.load_extension("luna_test_ext")
        await bot.reload_extension("luna_test_ext")
        assert "Greeter" in bot.cogs
        await bot.unload_extension("luna_test_ext")
        await bot.unload_extension("luna_test_ext")
        with pytest.raises(LunaError, match="no setup"):
            await bot.load_extension("luna_test_no_setup")

    try:
        asyncio.run(main())
    finally:
        for name in ("luna_test_ext", "luna_test_no_setup"):
            _ = sys.modules.pop(name, None)
    assert bot.cogs == {}
    assert bot.extensions == {}
    assert getattr(bot, "torn_down", 0) == 2


GUILD = json.dumps(
    {
        "id": "100",
        "name": "Luna",
        "owner_id": "1",
        "channels": [{"id": "200", "type": 0, "name": "general"}],
        "roles": [{"id": "100", "name": "@everyone", "permissions": "0"}],
    }
)


def test_snapshots_round_trip_and_bad_ones_are_ignored(tmp_path: Path, caplog: pytest.LogCaptureFixture) -> None:
    path = tmp_path / "nested" / "cache.snap"
    key = b"k" * 32

    async def main() -> None:
        async with FakeDiscord(discord()) as fake:
            assert await make_bot(fake).restore_snapshot() == [], "no snapshot configured"
            writer = make_bot(fake, snapshot=SnapshotConfig(path=path, key=key))
            assert writer.snapshot_key == key
            assert await writer.restore_snapshot() == [], "no file yet"
            await writer.prepare()
            writer.cache.apply("GUILD_CREATE", GUILD)
            await writer.write_snapshot()

            reader = make_bot(fake, snapshot=SnapshotConfig(path=path, key=key))
            await reader.prepare()
            assert await reader.restore_snapshot() == []
            guild = reader.cache.guild(100)
            assert guild is not None
            assert guild.name == "Luna"

            stranger = make_bot(fake, snapshot=SnapshotConfig(path=path, key=b"x" * 32))
            with caplog.at_level(logging.WARNING, logger="luna"):
                assert await stranger.restore_snapshot() == []
            assert stranger.cache.guild(100) is None
            assert "ignoring unreadable snapshot" in caplog.text

    asyncio.run(main())


def test_collect_stats_reports_deltas_not_totals() -> None:
    seen: list[Measurement] = []

    async def main() -> None:
        async with FakeDiscord(discord()) as fake:
            bot = make_bot(fake, metrics=CallbackSink(seen.append))
            await bot.prepare()
            bot.collect_stats()
            bot.collect_stats()

    asyncio.run(main())
    requests = [m.value for m in seen if m.name == "luna_rest_requests_total"]
    assert requests == [2.0, 0.0]
    assert {dict(m.labels)["resource"] for m in seen if m.name == "luna_cache_entries"} >= {"guilds", "users"}


def test_supervisor_commands_are_unknown_by_default() -> None:
    with pytest.raises(LunaError, match="unknown command 'reload'"):
        _ = asyncio.run(Bot("token").on_supervisor_command("reload", []))


def test_shard_ranges_are_compact_in_logs() -> None:
    assert _ranges([]) == "[]"
    assert _ranges([3]) == "3"
    assert _ranges([0, 1, 2, 5, 7, 8]) == "0-2,5,7-8"


@pytest.mark.xfail(strict=True, reason="bug: autocomplete cuts choice names to 100 characters but not string values")
def test_autocomplete_values_respect_discords_length_limit() -> None:
    async def main() -> _Response:
        async with FakeDiscord(discord(lambda _m, _p: (204, {}, b""))) as fake:
            bot = make_bot(fake)

            @bot.slash_command(description="Pick")
            async def pick(ctx: Context[Bot], item: Annotated[str, Option(description="Item")]) -> None:
                del ctx, item

            @pick.autocomplete("item")
            async def items(ctx: Context[Bot], current: str) -> list[Choice]:
                del ctx
                return [Choice("long", current * 150)]

            await bot.process_interaction(autocomplete("a"))
            return msgspec.json.decode(fake.bodies[0], type=_Response)

    assert len(asyncio.run(main()).data.choices[0].value) <= 100
