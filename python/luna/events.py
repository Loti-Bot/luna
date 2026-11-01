"""Typed gateway events.

Listeners subscribe by class, not by string: ``@bot.listen(MessageCreate)``. Only events
with at least one listener are forwarded from the Rust core, so unused event types cost
nothing beyond the cache update.
"""

from __future__ import annotations

from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from datetime import datetime
from typing import ClassVar, Protocol, override

import msgspec

from luna.models import (
    Application,
    AuditLogEntry,
    Guild,
    Interaction,
    Member,
    Message,
    Model,
    PartialChannel,
    PartialEmoji,
    Role,
    UnavailableGuild,
    User,
)

__all__ = (
    "ChannelCreate",
    "ChannelDelete",
    "ChannelUpdate",
    "Event",
    "GuildAuditLogEntryCreate",
    "GuildCreate",
    "GuildDelete",
    "GuildMemberAdd",
    "GuildMemberRemove",
    "GuildMemberUpdate",
    "GuildRoleCreate",
    "GuildRoleDelete",
    "GuildRoleUpdate",
    "GuildUpdate",
    "InteractionCreate",
    "Listener",
    "LoopBlocked",
    "MessageCreate",
    "MessageDelete",
    "MessageDeleteBulk",
    "MessageReactionAdd",
    "MessageReactionRemove",
    "MessageUpdate",
    "Ready",
    "ShardStatus",
    "TypingStart",
    "VoiceServerUpdate",
    "VoiceStateUpdate",
)


class Event(Protocol):
    """Anything that can be dispatched to listeners."""

    __event_name__: ClassVar[str]

    @property
    def shard_id(self) -> int: ...


class GatewayDispatch(Protocol):
    """A decoded gateway event; the shard id is filled in after decoding."""

    __event_name__: ClassVar[str]
    shard_id: int


class Ready(Model, kw_only=True):
    __event_name__: ClassVar[str] = "READY"
    shard_id: int = -1
    user: User
    guilds: list[UnavailableGuild] = msgspec.field(default_factory=list[UnavailableGuild])
    session_id: str = ""
    application: Application | None = None


class GuildCreate(Guild, kw_only=True):
    __event_name__: ClassVar[str] = "GUILD_CREATE"
    shard_id: int = -1


class GuildUpdate(Guild, kw_only=True):
    __event_name__: ClassVar[str] = "GUILD_UPDATE"
    shard_id: int = -1


class GuildDelete(Model, kw_only=True):
    __event_name__: ClassVar[str] = "GUILD_DELETE"
    shard_id: int = -1
    id: int
    unavailable: bool = False
    """True during an outage; False when the bot was removed from the guild."""


class ChannelCreate(PartialChannel, kw_only=True):
    __event_name__: ClassVar[str] = "CHANNEL_CREATE"
    shard_id: int = -1


class ChannelUpdate(PartialChannel, kw_only=True):
    __event_name__: ClassVar[str] = "CHANNEL_UPDATE"
    shard_id: int = -1


class ChannelDelete(PartialChannel, kw_only=True):
    __event_name__: ClassVar[str] = "CHANNEL_DELETE"
    shard_id: int = -1


class MessageCreate(Message, kw_only=True):
    __event_name__: ClassVar[str] = "MESSAGE_CREATE"
    shard_id: int = -1


class MessageUpdate(Model, kw_only=True):
    """Edits can carry only some fields; anything absent is ``None``."""

    __event_name__: ClassVar[str] = "MESSAGE_UPDATE"
    shard_id: int = -1
    id: int
    channel_id: int
    guild_id: int | None = None
    author: User | None = None
    content: str | None = None
    edited_timestamp: datetime | None = None


class MessageDelete(Model, kw_only=True):
    __event_name__: ClassVar[str] = "MESSAGE_DELETE"
    shard_id: int = -1
    id: int
    channel_id: int
    guild_id: int | None = None


class MessageDeleteBulk(Model, kw_only=True):
    __event_name__: ClassVar[str] = "MESSAGE_DELETE_BULK"
    shard_id: int = -1
    ids: list[int]
    channel_id: int
    guild_id: int | None = None


class MessageReactionAdd(Model, kw_only=True):
    __event_name__: ClassVar[str] = "MESSAGE_REACTION_ADD"
    shard_id: int = -1
    user_id: int
    channel_id: int
    message_id: int
    guild_id: int | None = None
    member: Member | None = None
    emoji: PartialEmoji
    message_author_id: int | None = None
    burst: bool = False

    def __post_init__(self) -> None:
        if self.member is not None and self.member.guild_id is None:
            self.member.guild_id = self.guild_id


class MessageReactionRemove(Model, kw_only=True):
    __event_name__: ClassVar[str] = "MESSAGE_REACTION_REMOVE"
    shard_id: int = -1
    user_id: int
    channel_id: int
    message_id: int
    guild_id: int | None = None
    emoji: PartialEmoji
    burst: bool = False


class InteractionCreate(Interaction, kw_only=True):
    __event_name__: ClassVar[str] = "INTERACTION_CREATE"
    shard_id: int = -1


class GuildMemberAdd(Member, kw_only=True):
    __event_name__: ClassVar[str] = "GUILD_MEMBER_ADD"
    shard_id: int = -1
    guild_id: int  # pyright: ignore[reportIncompatibleVariableOverride, reportGeneralTypeIssues] - always sent here


class GuildMemberUpdate(Member, kw_only=True):
    __event_name__: ClassVar[str] = "GUILD_MEMBER_UPDATE"
    shard_id: int = -1
    guild_id: int  # pyright: ignore[reportIncompatibleVariableOverride, reportGeneralTypeIssues] - always sent here


class GuildMemberRemove(Model, kw_only=True):
    __event_name__: ClassVar[str] = "GUILD_MEMBER_REMOVE"
    shard_id: int = -1
    guild_id: int
    user: User


class GuildRoleCreate(Model, kw_only=True):
    __event_name__: ClassVar[str] = "GUILD_ROLE_CREATE"
    shard_id: int = -1
    guild_id: int
    role: Role

    def __post_init__(self) -> None:
        self.role.guild_id = self.guild_id


class GuildRoleUpdate(Model, kw_only=True):
    __event_name__: ClassVar[str] = "GUILD_ROLE_UPDATE"
    shard_id: int = -1
    guild_id: int
    role: Role

    def __post_init__(self) -> None:
        self.role.guild_id = self.guild_id


class GuildRoleDelete(Model, kw_only=True):
    __event_name__: ClassVar[str] = "GUILD_ROLE_DELETE"
    shard_id: int = -1
    guild_id: int
    role_id: int


class GuildAuditLogEntryCreate(AuditLogEntry, kw_only=True):
    """Needs the ``GUILD_MODERATION`` intent and **View Audit Log** in that guild."""

    __event_name__: ClassVar[str] = "GUILD_AUDIT_LOG_ENTRY_CREATE"
    shard_id: int = -1
    guild_id: int


class VoiceStateUpdate(Model, kw_only=True):
    __event_name__: ClassVar[str] = "VOICE_STATE_UPDATE"
    shard_id: int = -1
    guild_id: int | None = None
    channel_id: int | None = None
    user_id: int
    member: Member | None = None
    session_id: str = ""
    self_mute: bool = False
    self_deaf: bool = False
    mute: bool = False
    deaf: bool = False

    def __post_init__(self) -> None:
        if self.member is not None and self.member.guild_id is None:
            self.member.guild_id = self.guild_id


class VoiceServerUpdate(Model, kw_only=True):
    """The voice server for a connection this bot requested. endpoint is None while
    Discord allocates a server; another update follows. token is a credential."""

    __event_name__: ClassVar[str] = "VOICE_SERVER_UPDATE"
    shard_id: int = -1
    guild_id: int
    token: str
    endpoint: str | None = None


class TypingStart(Model, kw_only=True):
    __event_name__: ClassVar[str] = "TYPING_START"
    shard_id: int = -1
    channel_id: int
    guild_id: int | None = None
    user_id: int
    timestamp: int = 0


@dataclass(slots=True, frozen=True)
class ShardStatus:
    """A shard changed state: ``identifying``, ``ready``, ``reconnecting``, ``fatal``..."""

    __event_name__: ClassVar[str] = "LUNA_SHARD_STATUS"
    shard_id: int
    status: str
    detail: str | None


@dataclass(slots=True, frozen=True)
class LoopBlocked:
    """The event loop did not run for ``duration`` seconds. See :mod:`luna.runtime.watchdog`."""

    __event_name__: ClassVar[str] = "LUNA_LOOP_BLOCKED"
    shard_id: int
    duration: float
    location: str
    stack: tuple[str, ...]


DISPATCH_EVENTS: dict[str, type[Model]] = {
    cls.__event_name__: cls
    for cls in (
        Ready,
        GuildCreate,
        GuildUpdate,
        GuildDelete,
        ChannelCreate,
        ChannelUpdate,
        ChannelDelete,
        MessageCreate,
        MessageUpdate,
        MessageDelete,
        MessageDeleteBulk,
        MessageReactionAdd,
        MessageReactionRemove,
        InteractionCreate,
        GuildMemberAdd,
        GuildMemberUpdate,
        GuildMemberRemove,
        GuildRoleCreate,
        GuildRoleUpdate,
        GuildRoleDelete,
        GuildAuditLogEntryCreate,
        VoiceStateUpdate,
        VoiceServerUpdate,
        TypingStart,
    )
}


class AnyListener(Protocol):
    @property
    def event_name(self) -> str: ...

    async def invoke(self, event: object) -> None: ...


class Listener[E: Event]:
    """A callback bound to one event type."""

    __slots__: tuple[str, ...] = ("callback", "event_type")

    event_type: type[E]
    callback: Callable[[E], Awaitable[None]]

    def __init__(self, event_type: type[E], callback: Callable[[E], Awaitable[None]]) -> None:
        self.event_type = event_type
        self.callback = callback

    @property
    def event_name(self) -> str:
        return self.event_type.__event_name__

    async def invoke(self, event: object) -> None:
        if isinstance(event, self.event_type):
            await self.callback(event)

    @override
    def __repr__(self) -> str:
        return f"Listener({self.event_type.__name__})"
