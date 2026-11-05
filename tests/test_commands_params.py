"""Argument conversion and validation for prefix text and slash options.

Command parsing as a whole is covered in test_commands.py; this file pins the converters.
"""

from __future__ import annotations

import asyncio
import json
from dataclasses import dataclass, replace
from enum import Enum
from typing import Annotated, Literal

import pytest

from luna._introspect import parameters
from luna.commands import BadArgument, Context
from luna.commands.params import Choice, Option, OptionType, Parameter, converter_for, resolve_parameter
from luna.models import Attachment, Member, PartialChannel, Resolved, Role, User
from tests.fakes import AUTHOR, FakeBot, FakeDiscord, Reply, message

GUILD = 500000000000000001
CHANNEL = 400000000000000001
OTHER_USER = 200000000000000009
ROLE = 600000000000000001


@dataclass(frozen=True)
class Info:
    name: str = "cmd"
    qualified_name: str = "cmd"
    description: str = ""


def context(bot: FakeBot, *, guild_id: int | None = GUILD, mentions: list[User] | None = None) -> Context[FakeBot]:
    return Context(
        bot,
        Info(),
        kind="prefix",
        author=AUTHOR,
        member=None,
        guild_id=guild_id,
        channel_id=CHANNEL,
        message=message("", mentions=mentions),
        prefix="!",
    )


def seeded_bot(base_url: str = "http://127.0.0.1:9/api/v10") -> FakeBot:
    bot = FakeBot(base_url)
    bot.cache.apply(
        "GUILD_CREATE",
        json.dumps(
            {
                "id": str(GUILD),
                "name": "g",
                "owner_id": str(AUTHOR.id),
                "channels": [{"id": str(CHANNEL), "type": 0, "name": "general"}],
                "roles": [
                    {"id": str(GUILD), "name": "@everyone", "permissions": "0"},
                    {"id": str(ROLE), "name": "Moderators", "permissions": "8"},
                ],
                "members": [{"user": {"id": str(AUTHOR.id), "username": "author"}, "roles": [], "nick": "boss"}],
            }
        ),
    )
    return bot


class Mode(Enum):
    FAST_START = 1
    SLOW = 2


async def _signature(required: str, optional: str = "", *, rest: str = "") -> None:
    del required, optional, rest


_REQUIRED, _OPTIONAL, _REST = parameters(_signature)


def param(annotation: object, *, default: object = ..., keyword_only: bool = False) -> Parameter:
    """Resolves a parameter named ``value`` annotated with ``annotation``.

    Starts from real introspected parameters so "no default" is represented as in a command.
    """
    base = _REST if keyword_only else _REQUIRED if default is ... else _OPTIONAL
    raw = replace(base, name="value", annotation=annotation)
    if default is not ...:
        raw = replace(raw, default=default)
    return resolve_parameter(raw)


def text(p: Parameter, raw: str, bot: FakeBot | None = None, *, guild_id: int | None = GUILD) -> object:
    return asyncio.run(p.convert_text(context(bot or seeded_bot(), guild_id=guild_id), raw))


def option(p: Parameter, value: str | float | bool, resolved: Resolved | None = None) -> object:
    return asyncio.run(p.convert_option(context(seeded_bot()), value, resolved))


@pytest.mark.parametrize(
    ("annotation", "raw", "expected"),
    [
        (int, "1,000", 1000),
        (int, "1_000", 1000),
        (int, "-5", -5),
        (float, "2.5", 2.5),
        (float, "1,000.5", 1000.5),
        (bool, "Yes", True),
        (bool, "off", False),
        (bool, "1", True),
        (str, "anything at all", "anything at all"),
    ],
)
def test_text_converters(annotation: type, raw: str, expected: object) -> None:
    assert text(param(annotation), raw) == expected


@pytest.mark.parametrize(
    ("annotation", "raw", "message"),
    [
        (int, "1.5", "value: '1.5' is not a whole number"),
        (float, "abc", "value: 'abc' is not a number"),
        (float, "nan", "value: must be a finite number"),
        (float, "-inf", "value: must be a finite number"),
        (bool, "maybe", "value: 'maybe' is not yes or no"),
    ],
)
def test_text_converter_errors_name_the_parameter(annotation: type, raw: str, message: str) -> None:
    with pytest.raises(BadArgument) as info:
        _ = text(param(annotation), raw)
    assert str(info.value) == message
    assert info.value.parameter == "value"


def test_option_values_of_the_right_type_pass_straight_through() -> None:
    assert option(param(int), 3) == 3
    assert option(param(int), "4") == 4
    assert option(param(float), 3) == 3.0
    assert isinstance(option(param(float), 3), float)
    assert option(param(float), "2.5") == 2.5
    assert option(param(bool), value=True) is True
    assert option(param(bool), "no") is False
    assert option(param(str), 5) == "5"
    with pytest.raises(BadArgument):
        _ = option(param(int), value=True)


def test_literals_pick_an_option_type_and_match_case_insensitively() -> None:
    word = param(Literal["Red", "Blue"])
    assert word.option_type == OptionType.STRING
    assert word.choices == (Choice("Red", "Red"), Choice("Blue", "Blue"))
    assert text(word, "blue") == "Blue"
    with pytest.raises(BadArgument, match="must be one of: Red, Blue"):
        _ = text(word, "green")
    assert param(Literal[1, 2]).option_type == OptionType.INTEGER
    assert param(Literal[1, 2.5]).option_type == OptionType.NUMBER
    assert text(param(Literal[1, 2]), "2") == 2


def test_literals_must_hold_plain_values() -> None:
    with pytest.raises(TypeError, match="Literal choices"):
        _ = converter_for(Literal[b"x"])


def test_enums_convert_by_name_and_offer_titled_choices() -> None:
    mode = param(Mode)
    assert mode.choices == (Choice("Fast Start", "fast_start"), Choice("Slow", "slow"))
    assert text(mode, "FAST_START") is Mode.FAST_START
    assert option(mode, "slow") is Mode.SLOW
    with pytest.raises(BadArgument, match="must be one of: fast_start, slow"):
        _ = text(mode, "medium")


def test_unsupported_types_and_unions_fail_when_declared() -> None:
    with pytest.raises(TypeError, match="no converter"):
        _ = converter_for(bytes)
    with pytest.raises(TypeError, match="unions other than"):
        _ = param(int | str)


type MaybeCount = Annotated[int, Option(name="count", min_value=1)] | None


def test_optional_annotated_aliased_and_keyword_only_shapes() -> None:
    optional = param(MaybeCount)
    assert not optional.required
    assert optional.display_name == "count"
    inner = param(Annotated[int | None, Option(max_value=3)])
    assert not inner.required
    rest = param(str, default="", keyword_only=True)
    assert rest.kind == "rest"
    assert rest.default == ""
    assert param(int).required


def test_validation_bounds_lengths_and_choices() -> None:
    bounded = param(Annotated[int, Option(name="days", min_value=0, max_value=7)])
    assert text(bounded, "7") == 7
    with pytest.raises(BadArgument, match="days: must be at most 7"):
        _ = text(bounded, "8")
    with pytest.raises(BadArgument, match="days: must be at least 0"):
        _ = option(bounded, -1)
    sized = param(Annotated[str, Option(min_length=2, max_length=3)])
    with pytest.raises(BadArgument, match="at least 2 characters"):
        _ = text(sized, "a")
    with pytest.raises(BadArgument, match="at most 3 characters"):
        _ = text(sized, "abcd")
    picked = param(Annotated[str, Option(choices=(Choice("A", "a"),))])
    assert picked.choices == (Choice("A", "a"),)
    with pytest.raises(BadArgument, match="not one of the choices"):
        _ = text(picked, "b")


def test_users_come_from_mentions_then_cache_then_rest() -> None:
    user = param(User)
    assert user.option_type == OptionType.USER
    mentioned = User(id=OTHER_USER, username="mentioned")
    bot = seeded_bot()
    assert asyncio.run(user.convert_text(context(bot, mentions=[mentioned]), f"<@!{OTHER_USER}>")) is mentioned
    cached = text(user, str(AUTHOR.id))
    assert isinstance(cached, User)
    assert cached.username == "author"
    with pytest.raises(BadArgument, match="is not a mention or user id"):
        _ = text(user, "someone")

    def handler(_method: str, path: str) -> Reply:
        if path.endswith(str(OTHER_USER)):
            return 200, {}, json.dumps({"id": str(OTHER_USER), "username": "fetched"}).encode()
        return 404, {}, b'{"code": 10013, "message": "Unknown User"}'

    async def main() -> None:
        async with FakeDiscord(handler) as fake:
            ctx = context(seeded_bot(fake.base_url))
            fetched = await user.convert_text(ctx, f"<@{OTHER_USER}>")
            assert isinstance(fetched, User)
            assert fetched.username == "fetched"
            with pytest.raises(BadArgument, match="user 200000000000000008 not found"):
                _ = await user.convert_text(ctx, "200000000000000008")

    asyncio.run(main())


def test_user_options_prefer_resolved_data() -> None:
    resolved_user = User(id=OTHER_USER, username="resolved")
    assert option(param(User), str(OTHER_USER), Resolved(users={OTHER_USER: resolved_user})) is resolved_user
    fallback = option(param(User), str(AUTHOR.id), Resolved())
    assert isinstance(fallback, User)
    assert fallback.id == AUTHOR.id


def test_members_need_a_guild_and_come_from_cache_or_rest() -> None:
    member = param(Member)
    cached = text(member, f"<@{AUTHOR.id}>")
    assert isinstance(cached, Member)
    assert cached.nick == "boss"
    assert cached.user is not None
    with pytest.raises(BadArgument, match="members only exist in servers"):
        _ = text(member, str(AUTHOR.id), guild_id=None)

    async def main() -> None:
        async with FakeDiscord(lambda _m, _p: (404, {}, b'{"code": 10007, "message": "Unknown Member"}')) as fake:
            ctx = context(seeded_bot(fake.base_url), mentions=[User(id=OTHER_USER, username="gone")])
            with pytest.raises(BadArgument, match="gone is not in this server"):
                _ = await member.convert_text(ctx, f"<@{OTHER_USER}>")

    asyncio.run(main())


def test_member_options_attach_the_resolved_user() -> None:
    user = User(id=OTHER_USER, username="u")
    resolved = Resolved(users={OTHER_USER: user}, members={OTHER_USER: Member(nick="n")})
    member = option(param(Member), str(OTHER_USER), resolved)
    assert isinstance(member, Member)
    assert member.user is user
    assert member.nick == "n"


def test_roles_match_by_mention_id_or_name() -> None:
    role = param(Role)
    for raw in (f"<@&{ROLE}>", str(ROLE), "moderators"):
        found = text(role, raw)
        assert isinstance(found, Role)
        assert found.id == ROLE
        assert found.permissions == 8
    with pytest.raises(BadArgument, match="role 'admins' not found"):
        _ = text(role, "admins")
    with pytest.raises(BadArgument, match="roles only exist in servers"):
        _ = text(role, str(ROLE), guild_id=None)
    resolved_role = Role(id=1, name="r")
    assert option(role, "1", Resolved(roles={1: resolved_role})) is resolved_role


def test_channels_must_be_in_this_guild() -> None:
    channel = param(PartialChannel)
    found = text(channel, f"<#{CHANNEL}>")
    assert isinstance(found, PartialChannel)
    assert found.name == "general"
    with pytest.raises(BadArgument, match="not found in this server"):
        _ = text(channel, str(CHANNEL), guild_id=GUILD + 1)
    with pytest.raises(BadArgument, match="is not a channel mention"):
        _ = text(channel, "general")
    resolved = PartialChannel(id=7, type=0)
    assert option(channel, "7", Resolved(channels={7: resolved})) is resolved


def test_attachments_only_come_from_interactions() -> None:
    attachment = param(Attachment)
    assert attachment.option_type == OptionType.ATTACHMENT
    with pytest.raises(BadArgument, match="attach a file"):
        _ = text(attachment, "x")
    with pytest.raises(BadArgument, match="missing from the interaction"):
        _ = option(attachment, "1", None)
    file = Attachment(id=1, filename="a.png")
    assert option(attachment, "1", Resolved(attachments={1: file})) is file
