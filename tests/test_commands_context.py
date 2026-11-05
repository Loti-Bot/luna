"""How a context answers: prefix messages, and the interaction response, edit and follow-up sequence."""

from __future__ import annotations

import asyncio
import json
from dataclasses import dataclass

import msgspec

from luna.commands import Context
from luna.models import Interaction, Member
from luna.models.permissions import Permissions
from tests.fakes import AUTHOR, FakeBot, FakeDiscord, Reply, message

GUILD = 500000000000000001
CHANNEL = 400000000000000001
BOT_USER = 900000000000000001
MESSAGE = json.dumps({"id": "77", "channel_id": str(CHANNEL), "author": {"id": str(BOT_USER)}}).encode()


@dataclass(frozen=True)
class Info:
    name: str = "cmd"
    qualified_name: str = "cmd"
    description: str = ""


def prefix_ctx(bot: FakeBot, *, guild_id: int | None = GUILD, member: Member | None = None) -> Context[FakeBot]:
    return Context(
        bot,
        Info(),
        kind="prefix",
        author=AUTHOR,
        member=member,
        guild_id=guild_id,
        channel_id=CHANNEL,
        message=message("!cmd"),
        prefix="!",
    )


def slash_ctx(bot: FakeBot, *, app_permissions: int = 0) -> Context[FakeBot]:
    interaction = Interaction(
        id=1,
        application_id=2,
        type=2,
        token="tok",
        guild_id=GUILD,
        channel_id=CHANNEL,
        user=AUTHOR,
        app_permissions=app_permissions,
    )
    return Context(
        bot,
        Info(),
        kind="slash",
        author=AUTHOR,
        member=None,
        guild_id=GUILD,
        channel_id=CHANNEL,
        interaction=interaction,
    )


def cached_bot(base_url: str = "http://127.0.0.1:9/api/v10", *, with_me: bool = True) -> FakeBot:
    bot = FakeBot(base_url)
    members: list[dict[str, object]] = [{"user": {"id": str(AUTHOR.id), "username": "author"}, "roles": []}]
    if with_me:
        members.append({"user": {"id": str(BOT_USER), "username": "bot"}, "roles": []})
        bot.cache.apply("READY", json.dumps({"user": {"id": str(BOT_USER), "username": "bot"}, "guilds": []}))
    bot.cache.apply(
        "GUILD_CREATE",
        json.dumps(
            {
                "id": str(GUILD),
                "name": "g",
                "owner_id": "1",
                "channels": [{"id": str(CHANNEL), "type": 0, "name": "general"}],
                "roles": [{"id": str(GUILD), "name": "@everyone", "permissions": "3072"}],
                "members": members,
            }
        ),
    )
    return bot


def test_basic_properties() -> None:
    bot = cached_bot()
    ctx = prefix_ctx(bot)
    assert ctx.bot is bot
    assert ctx.cache is bot.cache
    assert ctx.in_guild
    assert not ctx.responded
    assert ctx.invoked_with == "cmd", "defaults to the command name"
    assert not prefix_ctx(bot, guild_id=None).in_guild


def test_prefix_permissions_come_from_the_cache_and_fail_closed() -> None:
    perms = Permissions.VIEW_CHANNEL | Permissions.SEND_MESSAGES
    assert prefix_ctx(cached_bot()).permissions == perms
    assert prefix_ctx(cached_bot()).bot_permissions == perms
    assert prefix_ctx(FakeBot()).permissions == Permissions(0), "nothing cached means no permissions"
    assert prefix_ctx(cached_bot(with_me=False)).bot_permissions == Permissions(0)
    assert prefix_ctx(cached_bot(), guild_id=None).permissions == Permissions.direct_message()
    assert prefix_ctx(cached_bot(), guild_id=None).bot_permissions == Permissions(0)


def test_permissions_sent_by_discord_win_and_unknown_bits_are_dropped() -> None:
    member = Member(permissions=int(Permissions.ADMINISTRATOR))
    assert prefix_ctx(FakeBot(), member=member).permissions == Permissions.ADMINISTRATOR
    unknown_bit = 1 << 62
    ctx = slash_ctx(FakeBot(), app_permissions=int(Permissions.BAN_MEMBERS) | unknown_bit)
    assert ctx.bot_permissions == Permissions.BAN_MEMBERS


async def _record(fake: FakeDiscord) -> list[tuple[str, str, object]]:
    return [
        (method, path.removeprefix("/api/v10"), msgspec.json.decode(body) if body else None)
        for (method, path, _), body in zip(fake.requests, fake.bodies, strict=True)
    ]


def test_prefix_send_reply_and_defer() -> None:
    async def main() -> list[tuple[str, str, object]]:
        async with FakeDiscord(lambda _m, _p: (200, {}, MESSAGE)) as fake:
            ctx = prefix_ctx(FakeBot(fake.base_url))
            sent = await ctx.send("hi", ephemeral=True)
            assert sent.id == 77
            _ = await ctx.reply("re")
            await ctx.defer()
            return await _record(fake)

    sent, reply, typing = asyncio.run(main())
    assert sent[:2] == ("POST", f"/channels/{CHANNEL}/messages")
    assert isinstance(sent[2], dict)
    assert "flags" not in sent[2], "ephemeral is ignored outside interactions"
    assert sent[2]["allowed_mentions"] == {"parse": ["users"]}
    assert isinstance(reply[2], dict)
    assert reply[2]["message_reference"] == {"message_id": 300000000000000001, "channel_id": CHANNEL}
    assert typing[:2] == ("POST", f"/channels/{CHANNEL}/typing")


def test_interaction_responds_once_then_follows_up() -> None:
    def handler(_method: str, path: str) -> Reply:
        if "/callback" in path:
            return 200, {}, json.dumps({"resource": {"type": 4, "message": json.loads(MESSAGE)}}).encode()
        return 200, {}, MESSAGE

    async def main() -> tuple[list[tuple[str, str, object]], bool]:
        async with FakeDiscord(handler) as fake:
            ctx = slash_ctx(FakeBot(fake.base_url))
            first = await ctx.send("one", ephemeral=True)
            assert first.id == 77
            responded = ctx.responded
            _ = await ctx.send("two")
            await ctx.defer()
            return await _record(fake), responded

    (response, followup), responded = asyncio.run(main())
    assert responded
    assert response[0] == "POST"
    assert response[1].startswith("/interactions/1/tok/callback")
    assert isinstance(response[2], dict)
    assert response[2]["type"] == 4
    assert response[2]["data"]["flags"] == 64
    assert followup[:2] == ("POST", "/webhooks/2/tok")


def test_deferred_interaction_edits_the_original_response() -> None:
    async def main() -> list[tuple[str, str, object]]:
        async with FakeDiscord(lambda _m, _p: (200, {}, MESSAGE)) as fake:
            ctx = slash_ctx(FakeBot(fake.base_url))
            await ctx.defer(ephemeral=True)
            await ctx.defer()
            _ = await ctx.send("done")
            _ = await ctx.send("more")
            return await _record(fake)

    deferred, edit, followup = asyncio.run(main())
    assert deferred[1].startswith("/interactions/1/tok/callback")
    assert deferred[2] == {"type": 5, "data": {"flags": 64}}
    assert edit[:2] == ("PATCH", "/webhooks/2/tok/messages/@original")
    assert followup[:2] == ("POST", "/webhooks/2/tok")


def test_a_response_without_a_body_fetches_the_message_it_created() -> None:
    def handler(_method: str, path: str) -> Reply:
        return (204, {}, b"") if "/callback" in path else (200, {}, MESSAGE)

    async def main() -> list[tuple[str, str, object]]:
        async with FakeDiscord(handler) as fake:
            sent = await slash_ctx(FakeBot(fake.base_url)).send("hi")
            assert sent.id == 77
            return await _record(fake)

    _, fetch = asyncio.run(main())
    assert fetch == ("PATCH", "/webhooks/2/tok/messages/@original", {})
