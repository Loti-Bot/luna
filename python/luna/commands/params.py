"""Command parameters, declared with plain annotations."""

from __future__ import annotations

import enum
import re
from abc import ABC, abstractmethod
from collections.abc import Awaitable, Callable, Sequence
from dataclasses import dataclass, field
from datetime import UTC, datetime
from enum import IntEnum
from typing import TYPE_CHECKING, Literal, override

from luna._introspect import RawParameter, alias_value, annotated_parts, literal_values, union_members
from luna._native import Member as CachedMember
from luna._native import User as CachedUser
from luna.commands.errors import BadArgument
from luna.errors import HTTPException
from luna.models import Attachment, Member, PartialChannel, Resolved, Role, User

if TYPE_CHECKING:
    from luna.commands.context import BotLike, Context

__all__ = ("Choice", "Converter", "Option", "OptionType", "Parameter", "resolve_parameter")

type OptionValue = str | int | float | bool
type AnyContext = Context[BotLike]
type Autocomplete = Callable[[AnyContext, str], Awaitable[Sequence[Choice]]]

_MENTION = re.compile(r"<@!?(\d{15,21})>|(\d{15,21})")
_ROLE_MENTION = re.compile(r"<@&(\d{15,21})>|(\d{15,21})")
_CHANNEL_MENTION = re.compile(r"<#(\d{15,21})>|(\d{15,21})")
_TRUE = frozenset({"yes", "y", "true", "t", "1", "on", "enable", "enabled"})
_FALSE = frozenset({"no", "n", "false", "f", "0", "off", "disable", "disabled"})


class OptionType(IntEnum):
    SUB_COMMAND = 1
    SUB_COMMAND_GROUP = 2
    STRING = 3
    INTEGER = 4
    BOOLEAN = 5
    USER = 6
    CHANNEL = 7
    ROLE = 8
    MENTIONABLE = 9
    NUMBER = 10
    ATTACHMENT = 11


@dataclass(frozen=True, slots=True)
class Choice:
    name: str
    value: str | int | float


@dataclass(frozen=True, slots=True)
class Option:
    """Extra metadata for a parameter: ``Annotated[int, Option(min_value=1)]``."""

    description: str = ""
    name: str | None = None
    min_value: float | None = None
    max_value: float | None = None
    min_length: int | None = None
    max_length: int | None = None
    choices: tuple[Choice, ...] = ()
    autocomplete: Autocomplete | None = None
    channel_types: tuple[int, ...] = ()


class Converter[T](ABC):
    """Turns raw input into ``T``. Subclass it for custom argument types."""

    option_type: OptionType = OptionType.STRING

    @abstractmethod
    async def from_text(self, ctx: AnyContext, text: str) -> T: ...

    async def from_option(self, ctx: AnyContext, value: OptionValue, resolved: Resolved | None) -> T:
        del resolved
        return await self.from_text(ctx, str(value))

    def choices(self) -> tuple[Choice, ...]:
        return ()


class _Str(Converter[str]):
    @override
    async def from_text(self, ctx: AnyContext, text: str) -> str:
        return text


class _Int(Converter[int]):
    option_type: OptionType = OptionType.INTEGER

    @override
    async def from_text(self, ctx: AnyContext, text: str) -> int:
        try:
            return int(text.replace(",", "").replace("_", ""))
        except ValueError:
            raise BadArgument("value", f"{text!r} is not a whole number") from None

    @override
    async def from_option(self, ctx: AnyContext, value: OptionValue, resolved: Resolved | None) -> int:
        if isinstance(value, int) and not isinstance(value, bool):
            return value
        return await self.from_text(ctx, str(value))


class _Float(Converter[float]):
    option_type: OptionType = OptionType.NUMBER

    @override
    async def from_text(self, ctx: AnyContext, text: str) -> float:
        try:
            value = float(text.replace(",", ""))
        except ValueError:
            raise BadArgument("value", f"{text!r} is not a number") from None
        if value != value or value in {float("inf"), float("-inf")}:  # noqa: PLR0124 - NaN check
            raise BadArgument("value", "must be a finite number")
        return value

    @override
    async def from_option(self, ctx: AnyContext, value: OptionValue, resolved: Resolved | None) -> float:
        if isinstance(value, (int, float)) and not isinstance(value, bool):
            return float(value)
        return await self.from_text(ctx, str(value))


class _Bool(Converter[bool]):
    option_type: OptionType = OptionType.BOOLEAN

    @override
    async def from_text(self, ctx: AnyContext, text: str) -> bool:
        lowered = text.lower()
        if lowered in _TRUE:
            return True
        if lowered in _FALSE:
            return False
        raise BadArgument("value", f"{text!r} is not yes or no")

    @override
    async def from_option(self, ctx: AnyContext, value: OptionValue, resolved: Resolved | None) -> bool:
        return value if isinstance(value, bool) else await self.from_text(ctx, str(value))


class _Literal(Converter[str | int | float]):
    values: tuple[str | int | float, ...]
    option_type: OptionType

    def __init__(self, values: tuple[str | int | float, ...]) -> None:
        self.values = values

        value_types = {type(value) for value in values}
        if value_types == {int}:
            self.option_type = OptionType.INTEGER
        elif value_types <= {int, float}:
            self.option_type = OptionType.NUMBER
        else:
            self.option_type = OptionType.STRING

    @override
    async def from_text(self, ctx: AnyContext, text: str) -> str | int | float:
        for value in self.values:
            if str(value).lower() == text.lower():
                return value

        allowed = ", ".join(str(value) for value in self.values)
        raise BadArgument("value", f"must be one of: {allowed}")

    @override
    def choices(self) -> tuple[Choice, ...]:
        return tuple(Choice(str(value), value) for value in self.values)


class _Enum[E: enum.Enum](Converter[E]):
    enum_type: type[E]

    def __init__(self, enum_type: type[E]) -> None:
        self.enum_type = enum_type

    @override
    async def from_text(self, ctx: AnyContext, text: str) -> E:
        lowered = text.lower()
        for member in self.enum_type:
            if member.name.lower() == lowered:
                return member

        allowed = ", ".join(member.name.lower() for member in self.enum_type)
        raise BadArgument("value", f"must be one of: {allowed}")

    @override
    async def from_option(self, ctx: AnyContext, value: OptionValue, resolved: Resolved | None) -> E:
        return await self.from_text(ctx, str(value))

    @override
    def choices(self) -> tuple[Choice, ...]:
        return tuple(Choice(member.name.replace("_", " ").title(), member.name.lower()) for member in self.enum_type)


def _snowflake(pattern: re.Pattern[str], text: str) -> int | None:
    match = pattern.fullmatch(text.strip())
    if match is None:
        return None
    return int(match.group(1) or match.group(2))


def user_from_cache(u: CachedUser) -> User:
    return User(
        id=u.id,
        username=u.username,
        global_name=u.global_name,
        discriminator=str(u.discriminator),
        avatar=u.avatar,
        bot=u.bot,
        system=u.system,
        public_flags=u.public_flags,
    )


def _from_unix_ms(timestamp_ms: int | None) -> datetime | None:
    return datetime.fromtimestamp(timestamp_ms / 1000, tz=UTC) if timestamp_ms is not None else None


def member_from_cache(m: CachedMember, user: User | None) -> Member:
    return Member(
        user=user,
        # Without it the member's own actions (timeout, add_role, kick...) can't reach Discord.
        guild_id=m.guild_id,
        nick=m.nick,
        avatar=m.avatar,
        roles=m.roles,
        joined_at=_from_unix_ms(m.joined_at),
        premium_since=_from_unix_ms(m.premium_since),
        pending=m.pending,
        flags=m.flags,
        communication_disabled_until=_from_unix_ms(m.communication_disabled_until),
    )


class _User(Converter[User]):
    option_type: OptionType = OptionType.USER

    @override
    async def from_text(self, ctx: AnyContext, text: str) -> User:
        user_id = _snowflake(_MENTION, text)
        if user_id is None:
            raise BadArgument("user", f"{text!r} is not a mention or user id")

        if ctx.message is not None:
            for mentioned in ctx.message.mentions:
                if mentioned.id == user_id:
                    return mentioned

        cached = ctx.cache.user(user_id)
        if cached is not None:
            return user_from_cache(cached)

        try:
            return await ctx.bot.rest.get_user(user_id)
        except HTTPException:
            raise BadArgument("user", f"user {user_id} not found") from None

    @override
    async def from_option(self, ctx: AnyContext, value: OptionValue, resolved: Resolved | None) -> User:
        user = resolved.users.get(int(value)) if resolved is not None else None
        return user if user is not None else await self.from_text(ctx, str(value))


class _Member(Converter[Member]):
    option_type: OptionType = OptionType.USER

    @override
    async def from_text(self, ctx: AnyContext, text: str) -> Member:
        if ctx.guild_id is None:
            raise BadArgument("member", "members only exist in servers")

        user = await _User().from_text(ctx, text)
        cached = ctx.cache.member(ctx.guild_id, user.id)
        if cached is not None:
            return member_from_cache(cached, user)

        try:
            return await ctx.bot.rest.get_member(ctx.guild_id, user.id)
        except HTTPException:
            raise BadArgument("member", f"{user.display_name} is not in this server") from None

    @override
    async def from_option(self, ctx: AnyContext, value: OptionValue, resolved: Resolved | None) -> Member:
        if resolved is not None:
            member = resolved.members.get(int(value))
            if member is not None:
                member.user = resolved.users.get(int(value))
                return member
        return await self.from_text(ctx, str(value))


class _Role(Converter[Role]):
    option_type: OptionType = OptionType.ROLE

    @override
    async def from_text(self, ctx: AnyContext, text: str) -> Role:
        if ctx.guild_id is None:
            raise BadArgument("role", "roles only exist in servers")
        role_id = _snowflake(_ROLE_MENTION, text)
        for cached in ctx.cache.guild_roles(ctx.guild_id):
            if cached.id == role_id or (role_id is None and cached.name.lower() == text.lower()):
                return Role(
                    id=cached.id,
                    name=cached.name,
                    color=cached.color,
                    position=cached.position,
                    permissions=cached.permissions,
                    hoist=cached.hoist,
                    managed=cached.managed,
                    mentionable=cached.mentionable,
                )

        raise BadArgument("role", f"role {text!r} not found")

    @override
    async def from_option(self, ctx: AnyContext, value: OptionValue, resolved: Resolved | None) -> Role:
        role = resolved.roles.get(int(value)) if resolved is not None else None
        return role if role is not None else await self.from_text(ctx, str(value))


class _Channel(Converter[PartialChannel]):
    option_type: OptionType = OptionType.CHANNEL

    @override
    async def from_text(self, ctx: AnyContext, text: str) -> PartialChannel:
        channel_id = _snowflake(_CHANNEL_MENTION, text)
        if channel_id is None:
            raise BadArgument("channel", f"{text!r} is not a channel mention or id")

        cached = ctx.cache.channel(channel_id)
        if cached is None or cached.guild_id != ctx.guild_id:
            raise BadArgument("channel", f"channel {channel_id} not found in this server")
        return PartialChannel(
            id=cached.id, type=cached.kind, name=cached.name, guild_id=cached.guild_id, parent_id=cached.parent_id
        )

    @override
    async def from_option(self, ctx: AnyContext, value: OptionValue, resolved: Resolved | None) -> PartialChannel:
        channel = resolved.channels.get(int(value)) if resolved is not None else None
        return channel if channel is not None else await self.from_text(ctx, str(value))


class _Attachment(Converter[Attachment]):
    option_type: OptionType = OptionType.ATTACHMENT

    @override
    async def from_text(self, ctx: AnyContext, text: str) -> Attachment:
        raise BadArgument("attachment", "attach a file to the message")

    @override
    async def from_option(self, ctx: AnyContext, value: OptionValue, resolved: Resolved | None) -> Attachment:
        attachment = resolved.attachments.get(int(value)) if resolved is not None else None
        if attachment is None:
            raise BadArgument("attachment", "attachment missing from the interaction")
        return attachment


_BUILTIN: dict[object, Converter[object]] = {
    str: _Str(),
    int: _Int(),
    float: _Float(),
    bool: _Bool(),
    User: _User(),
    Member: _Member(),
    Role: _Role(),
    PartialChannel: _Channel(),
    Attachment: _Attachment(),
}


def converter_for(tp: object) -> Converter[object]:
    builtin = _BUILTIN.get(tp)
    if builtin is not None:
        return builtin

    values = literal_values(tp)
    if values is not None:
        literals = tuple(value for value in values if isinstance(value, (str, int, float)))
        if len(literals) != len(values) or not literals:
            msg = f"Literal choices must be str, int or float: {tp!r}"
            raise TypeError(msg)
        return _Literal(literals)

    if isinstance(tp, type) and issubclass(tp, enum.Enum):
        return _Enum(tp)

    msg = f"no converter for {tp!r}; annotate with Annotated[T, YourConverter()]"
    raise TypeError(msg)


@dataclass(frozen=True, slots=True)
class Parameter:
    name: str
    display_name: str
    kind: Literal["positional", "rest", "variadic"]
    required: bool
    default: object
    converter: Converter[object]
    option: Option = field(default_factory=Option)

    @property
    def option_type(self) -> OptionType:
        return self.converter.option_type

    @property
    def choices(self) -> tuple[Choice, ...]:
        return self.option.choices or self.converter.choices()

    def validate(self, value: object) -> object:
        option = self.option

        if isinstance(value, (int, float)) and not isinstance(value, bool):
            if option.min_value is not None and value < option.min_value:
                raise BadArgument(self.display_name, f"must be at least {option.min_value:g}")
            if option.max_value is not None and value > option.max_value:
                raise BadArgument(self.display_name, f"must be at most {option.max_value:g}")

        if isinstance(value, str):
            if option.min_length is not None and len(value) < option.min_length:
                raise BadArgument(self.display_name, f"must be at least {option.min_length} characters")
            if option.max_length is not None and len(value) > option.max_length:
                raise BadArgument(self.display_name, f"must be at most {option.max_length} characters")

        if option.choices and value not in {choice.value for choice in option.choices}:
            raise BadArgument(self.display_name, "is not one of the choices")
        return value

    async def convert_text(self, ctx: AnyContext, text: str) -> object:
        try:
            return self.validate(await self.converter.from_text(ctx, text))
        except BadArgument as error:
            raise BadArgument(self.display_name, str(error).split(": ", 1)[-1]) from None

    async def convert_option(self, ctx: AnyContext, value: OptionValue, resolved: Resolved | None) -> object:
        try:
            return self.validate(await self.converter.from_option(ctx, value, resolved))
        except BadArgument as error:
            raise BadArgument(self.display_name, str(error).split(": ", 1)[-1]) from None


def _unwrap(name: str, annotation: object) -> tuple[object, Option, Converter[object] | None, bool]:
    """Peels ``Annotated``, ``| None`` and ``type`` aliases in any order: ``Annotated[T, ...] | None``,
    ``Annotated[T | None, ...]`` and ``Mode | None`` with ``type Mode = Literal[...]`` are all accepted."""
    option = Option()
    converter: Converter[object] | None = None
    optional = False

    while True:
        if (aliased := alias_value(annotation)) is not None:
            annotation = aliased
            continue

        parts = annotated_parts(annotation)
        if parts is not None:
            annotation, metadata = parts
            for extra in metadata:
                if isinstance(extra, Option):
                    option = extra
                elif isinstance(extra, Converter):
                    converter = extra
            continue

        members = union_members(annotation)
        if members is None:
            return annotation, option, converter, optional

        concrete = [member for member in members if member is not type(None)]
        optional = optional or len(concrete) != len(members)
        if len(concrete) != 1:
            msg = f"parameter {name!r}: unions other than `T | None` are not supported"
            raise TypeError(msg)
        annotation = concrete[0]


def resolve_parameter(raw: RawParameter) -> Parameter:
    annotation, option, converter, optional = _unwrap(raw.name, raw.annotation)
    if converter is None:
        converter = converter_for(annotation)

    kind: Literal["positional", "rest", "variadic"]
    match raw.kind:
        case "positional":
            kind = "positional"
        case "keyword_only":
            kind = "rest"
        case "var_positional":
            kind = "variadic"

    required = not (raw.has_default or optional or kind == "variadic")
    default = raw.default if raw.has_default else None
    return Parameter(raw.name, option.name or raw.name, kind, required, default, converter, option)
