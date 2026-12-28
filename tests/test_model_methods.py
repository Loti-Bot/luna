from __future__ import annotations

import asyncio
import contextvars
from datetime import timedelta

import msgspec
import pytest

from luna._native import RestClient
from luna.events import GuildRoleCreate, MessageCreate
from luna.models import (
    IS_COMPONENTS_V2,
    Interaction,
    Member,
    Message,
    PartialChannel,
    Role,
    TextDisplay,
    User,
    Webhook,
)
from luna.models._state import bind
from luna.rest import HTTPClient
from tests.fakes import FakeDiscord, Reply

MESSAGE = b'{"id": "1", "channel_id": "2", "author": {"id": "3"}}'
GUILD_MESSAGE = (
    b'{"id": "10", "channel_id": "20", "guild_id": "30", "author": {"id": "40", "username": "ann"},'
    b' "member": {"nick": "Ann", "roles": ["50"]}}'
)


class _Flags(msgspec.Struct):
    flags: int


class _Callback(msgspec.Struct):
    type: int
    data: dict[str, object]


def _client(fake: FakeDiscord) -> HTTPClient:
    return HTTPClient(RestClient("Bot bot-token", base_url=fake.base_url, max_retries=0))


def _ok(body: bytes = MESSAGE) -> Reply:
    return 200, {}, body


def test_methods_without_a_bound_client_explain_how_to_bind() -> None:
    message = msgspec.json.decode(MESSAGE, type=Message, strict=False)

    async def main() -> None:
        with pytest.raises(RuntimeError, match=r"luna.bind"):
            _ = await message.reply("hi")

    # A fresh context, so a Bot created by another test cannot leak its binding in.
    contextvars.Context().run(asyncio.run, main())


def test_message_member_inherits_the_author_and_guild() -> None:
    event = msgspec.json.decode(GUILD_MESSAGE, type=MessageCreate, strict=False)
    assert event.member is not None
    assert event.member.guild_id == 30
    assert event.member.id == 40
    assert event.channel.id == 20
    assert event.channel.guild_id == 30


def test_reply_references_the_message_and_does_not_ping_by_default() -> None:
    async def main() -> None:
        async with FakeDiscord(lambda _method, _path: _ok()) as fake:
            _ = bind(_client(fake))
            message = msgspec.json.decode(GUILD_MESSAGE, type=Message, strict=False)
            _ = await message.reply("pong")
            _ = await message.reply("loud", mention_author=True)
            (method, path, _), _ = fake.requests
            assert (method, path) == ("POST", "/api/v10/channels/20/messages")
            quiet = msgspec.json.decode(fake.bodies[0], type=dict[str, object])
            loud = msgspec.json.decode(fake.bodies[1], type=dict[str, object])
            assert quiet["message_reference"] == {"message_id": 10, "channel_id": 20}
            assert quiet["allowed_mentions"] == {"parse": ["users"]}
            assert loud["allowed_mentions"] == {"parse": ["users"], "replied_user": True}

    asyncio.run(main())


def test_message_actions_hit_their_routes() -> None:
    async def main() -> None:
        async with FakeDiscord(lambda _method, _path: _ok()) as fake:
            _ = bind(_client(fake))
            message = msgspec.json.decode(GUILD_MESSAGE, type=Message, strict=False)
            _ = await message.edit("new")
            await message.add_reaction("👍")
            await message.remove_reaction("👍", User(id=7))
            await message.pin(reason="good")
            await message.delete()
            _ = await message.channel.send("hello", reply_to=message)
            assert [(method, path) for method, path, _ in fake.requests] == [
                ("PATCH", "/api/v10/channels/20/messages/10"),
                ("PUT", "/api/v10/channels/20/messages/10/reactions/%F0%9F%91%8D/@me"),
                ("DELETE", "/api/v10/channels/20/messages/10/reactions/%F0%9F%91%8D/7"),
                ("PUT", "/api/v10/channels/20/messages/pins/10"),
                ("DELETE", "/api/v10/channels/20/messages/10"),
                ("POST", "/api/v10/channels/20/messages"),
            ]
            assert fake.requests[3][2]["x-audit-log-reason"] == "good"
            assert msgspec.json.decode(fake.bodies[0]) == {"content": "new"}

    asyncio.run(main())


def test_member_moderation_uses_the_guild_it_came_from() -> None:
    async def main() -> None:
        async with FakeDiscord(lambda _method, _path: _ok(b'{"roles": []}')) as fake:
            _ = bind(_client(fake))
            message = msgspec.json.decode(GUILD_MESSAGE, type=Message, strict=False)
            member = message.member
            assert member is not None
            await member.add_role(Role(id=60))
            await member.kick(reason="spam")
            await member.ban(delete_message_seconds=60)
            _ = await member.timeout(timedelta(minutes=5))
            assert [(method, path) for method, path, _ in fake.requests] == [
                ("PUT", "/api/v10/guilds/30/members/40/roles/60"),
                ("DELETE", "/api/v10/guilds/30/members/40"),
                ("PUT", "/api/v10/guilds/30/bans/40"),
                ("PATCH", "/api/v10/guilds/30/members/40"),
            ]
            assert msgspec.json.decode(fake.bodies[2]) == {"delete_message_seconds": 60}
            assert "communication_disabled_until" in msgspec.json.decode(fake.bodies[3])

    asyncio.run(main())


def test_member_without_a_guild_says_so() -> None:
    async def main() -> None:
        _ = bind(HTTPClient(RestClient("t", base_url="http://127.0.0.1:9")))
        with pytest.raises(ValueError, match="no guild_id"):
            await Member(user=User(id=1)).kick()

    asyncio.run(main())


def test_rest_members_and_roles_carry_their_guild() -> None:
    def handler(_method: str, path: str) -> Reply:
        if path.endswith("/roles"):
            return _ok(b'[{"id": "5"}]')
        return _ok(b'{"user": {"id": "9"}}')

    async def main() -> None:
        async with FakeDiscord(handler) as fake:
            http = _client(fake)
            assert (await http.get_member(3, 9)).guild_id == 3
            assert [role.guild_id for role in await http.get_roles(3)] == [3]

    asyncio.run(main())


def test_role_events_set_the_role_guild() -> None:
    raw = b'{"guild_id": "8", "role": {"id": "4"}}'
    event = msgspec.json.decode(raw, type=GuildRoleCreate, strict=False)
    assert event.role.guild_id == 8


def test_interaction_respond_and_followup() -> None:
    raw = (
        b'{"id": "1", "application_id": "2", "type": 2, "token": "tok", "guild_id": "3",'
        b' "member": {"user": {"id": "4"}},'
        b' "data": {"resolved": {"users": {"5": {"id": "5"}}, "members": {"5": {"nick": "x"}}}}}'
    )

    async def main() -> None:
        async with FakeDiscord(lambda _method, _path: _ok(b"")) as fake:
            _ = bind(_client(fake))
            interaction = msgspec.json.decode(raw, type=Interaction, strict=False)
            assert interaction.member is not None
            assert interaction.member.guild_id == 3
            assert interaction.data is not None
            assert interaction.data.resolved is not None
            resolved = interaction.data.resolved.members[5]
            assert (resolved.guild_id, resolved.id) == (3, 5)
            assert await interaction.respond("hi", ephemeral=True) is None
            ((method, path, headers),) = fake.requests
            assert (method, path.split("?")[0]) == ("POST", "/api/v10/interactions/1/tok/callback")
            assert "authorization" not in headers
            body = msgspec.json.decode(fake.bodies[0], type=_Callback)
            assert body.type == 4
            assert body.data["flags"] == 64

    asyncio.run(main())


def test_layout_components_switch_the_message_to_components_v2() -> None:
    async def main() -> None:
        async with FakeDiscord(lambda _method, _path: _ok()) as fake:
            _ = bind(_client(fake))
            channel = PartialChannel(id=20)
            layout = [TextDisplay(content="hi")]
            _ = await channel.send(components=layout)
            message = msgspec.json.decode(MESSAGE, type=Message, strict=False)
            _ = await message.edit(components=layout)
            webhook = Webhook(id=5, type=1, token="hook-token")
            _ = await webhook.send(components=layout)
            for body in fake.bodies:
                assert msgspec.json.decode(body, type=_Flags).flags == IS_COMPONENTS_V2
            with pytest.raises(ValueError, match="Components v2"):
                # The overloads reject this mix; the ignore fails the type check if they stop doing so.
                _ = await channel.send("text", components=layout)  # pyright: ignore[reportArgumentType]

    asyncio.run(main())


def test_show_modal_sends_a_modal_and_modal_values_read_the_submission() -> None:
    from luna.models import Label, TextInput  # noqa: PLC0415 - only this test needs them

    interaction = msgspec.json.decode(
        b'{"id": "1", "application_id": "2", "type": 2, "token": "tok"}', type=Interaction, strict=False
    )

    async def main() -> None:
        async with FakeDiscord(lambda _method, _path: (204, {}, b"")) as fake:
            _ = bind(_client(fake))
            field = Label(label="Title", component=TextInput(custom_id="title", style=1))
            await interaction.show_modal("editor:7", "Edit embed", [field])
            sent = msgspec.json.decode(fake.bodies[0], type=_Callback)
            assert sent.type == 9
            assert sent.data["custom_id"] == "editor:7"
            assert sent.data["title"] == "Edit embed"
            with pytest.raises(ValueError, match="at most 5"):
                await interaction.show_modal("x", "x", [field] * 6)

    asyncio.run(main())

    body = {
        "id": "1",
        "application_id": "2",
        "type": 5,
        "token": "tok",
        "data": {
            "custom_id": "editor:7",
            "components": [
                {"type": 18, "id": 1, "component": {"type": 4, "id": 2, "custom_id": "title", "value": "hello"}},
                {"type": 1, "components": [{"type": 4, "custom_id": "body", "value": ""}]},
                {"type": 18, "component": {"type": 3, "custom_id": "kind", "values": ["embed"]}},
            ],
        },
    }
    submitted = msgspec.json.decode(msgspec.json.encode(body), type=Interaction, strict=False)
    assert submitted.modal_values() == {"title": "hello", "body": "", "kind": ["embed"]}


def test_a_message_keeps_its_components_as_sent() -> None:
    raw = (
        b'{"id": "1", "channel_id": "2", "author": {"id": "3", "username": "loti"}, "flags": 32768,'
        b' "components": [{"type": 17, "components": [{"type": 10, "content": "Hello"}]}]}'
    )
    message = msgspec.json.decode(raw, type=Message, strict=False)
    assert [msgspec.json.decode(component) for component in message.components] == [
        {"type": 17, "components": [{"type": 10, "content": "Hello"}]}
    ]


def test_a_user_keeps_their_decoration_nameplate_and_server_tag() -> None:
    raw = (
        b'{"id": "3", "username": "sam", "avatar_decoration_data": {"asset": "a_1", "sku_id": "9"},'
        b' "collectibles": {"nameplate": {"asset": "nameplates/twilight/", "palette": "cobalt", "label": "x"}},'
        b' "primary_guild": {"identity_guild_id": "7", "identity_enabled": true, "tag": "LOTI", "badge": "b1"}}'
    )
    user = msgspec.json.decode(raw, type=User, strict=False)
    assert user.avatar_decoration_data
    assert user.avatar_decoration_data.asset == "a_1"
    assert user.collectibles
    assert user.collectibles.nameplate
    assert user.collectibles.nameplate.palette == "cobalt"
    assert user.primary_guild
    assert user.primary_guild.tag == "LOTI"
    assert user.primary_guild.identity_guild_id == 7


def test_modal_values_read_checkboxes_radio_groups_and_checkbox_groups() -> None:
    body = {
        "id": "1",
        "application_id": "2",
        "type": 5,
        "token": "tok",
        "data": {
            "custom_id": "settings",
            "components": [
                {"type": 18, "component": {"type": 23, "custom_id": "on", "value": True}},
                {"type": 18, "component": {"type": 23, "custom_id": "off", "value": False}},
                {"type": 18, "component": {"type": 21, "custom_id": "mode", "value": "button"}},
                {"type": 18, "component": {"type": 21, "custom_id": "unpicked", "value": None}},
                {"type": 18, "component": {"type": 22, "custom_id": "parts", "values": ["a", "c"]}},
            ],
        },
    }
    submitted = msgspec.json.decode(msgspec.json.encode(body), type=Interaction, strict=False)
    assert submitted.modal_values() == {
        "on": "true",
        "off": "false",
        "mode": "button",
        "unpicked": [],
        "parts": ["a", "c"],
    }
