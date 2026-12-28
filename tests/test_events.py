from __future__ import annotations

import asyncio

import msgspec
import pytest

from luna.events import (
    DISPATCH_EVENTS,
    GuildDelete,
    GuildMemberAdd,
    GuildRoleUpdate,
    Listener,
    MessageCreate,
    MessageDelete,
    MessageReactionAdd,
    MessageUpdate,
    Ready,
    VoiceStateUpdate,
)

USER = {"id": "5", "username": "u"}


def decode[T](kind: type[T], payload: object) -> T:
    return msgspec.json.decode(msgspec.json.encode(payload), type=kind, strict=False)


def test_every_dispatch_event_is_registered_under_its_gateway_name() -> None:
    for name, cls in DISPATCH_EVENTS.items():
        assert name.isupper()
        assert getattr(cls, "__event_name__", None) == name
    assert DISPATCH_EVENTS["MESSAGE_CREATE"] is MessageCreate
    assert len(set(DISPATCH_EVENTS.values())) == len(DISPATCH_EVENTS)


def test_events_default_to_an_unknown_shard_until_the_runtime_fills_it() -> None:
    event = decode(MessageDelete, {"id": "1", "channel_id": "2"})
    assert event.shard_id == -1
    assert event.guild_id is None


def test_ready_decodes_without_optional_fields() -> None:
    ready = decode(Ready, {"user": USER, "guilds": [{"id": "9", "unavailable": True}]})
    assert ready.user.id == 5
    assert [guild.id for guild in ready.guilds] == [9]
    assert ready.session_id == ""
    assert ready.application is None


def test_guild_delete_tells_an_outage_from_a_removal() -> None:
    assert decode(GuildDelete, {"id": "1", "unavailable": True}).unavailable
    assert not decode(GuildDelete, {"id": "1"}).unavailable


def test_partial_message_updates_leave_absent_fields_none() -> None:
    update = decode(MessageUpdate, {"id": "1", "channel_id": "2", "content": "edited"})
    assert update.content == "edited"
    assert update.author is None
    assert update.edited_timestamp is None


@pytest.mark.parametrize(
    ("kind", "payload"),
    [
        (
            MessageReactionAdd,
            {
                "user_id": "5",
                "channel_id": "2",
                "message_id": "3",
                "guild_id": "7",
                "emoji": {"name": "x"},
                "member": {"user": USER, "roles": []},
            },
        ),
        (
            VoiceStateUpdate,
            {"user_id": "5", "guild_id": "7", "channel_id": "8", "member": {"user": USER, "roles": []}},
        ),
    ],
)
def test_nested_members_inherit_the_event_guild(
    kind: type[MessageReactionAdd | VoiceStateUpdate], payload: dict[str, object]
) -> None:
    event = decode(kind, payload)
    assert event.member is not None
    assert event.member.guild_id == 7


def test_nested_member_keeps_its_own_guild_and_missing_members_stay_none() -> None:
    event = decode(
        VoiceStateUpdate,
        {"user_id": "5", "guild_id": "7", "member": {"user": USER, "roles": [], "guild_id": "6"}},
    )
    assert event.member is not None
    assert event.member.guild_id == 6
    assert decode(VoiceStateUpdate, {"user_id": "5"}).member is None


def test_role_and_member_events_carry_their_guild() -> None:
    role = decode(GuildRoleUpdate, {"guild_id": "7", "role": {"id": "1", "name": "mod"}})
    assert role.role.guild_id == 7
    member = decode(GuildMemberAdd, {"guild_id": "7", "user": USER, "roles": []})
    assert member.guild_id == 7


def test_listener_only_runs_for_its_event_type() -> None:
    seen: list[int] = []

    async def on_delete(event: MessageDelete) -> None:
        seen.append(event.id)

    listener = Listener(MessageDelete, on_delete)
    assert listener.event_name == "MESSAGE_DELETE"
    assert repr(listener) == "Listener(MessageDelete)"

    async def main() -> None:
        await listener.invoke(decode(MessageDelete, {"id": "1", "channel_id": "2"}))
        await listener.invoke(decode(MessageUpdate, {"id": "3", "channel_id": "2"}))
        await listener.invoke(object())

    asyncio.run(main())
    assert seen == [1]
