"""Cache configuration.

Every resource kind has its own :class:`Limit`: turn it off, cap the entry count (least
recently used entries are evicted in batches), or expire entries some time after their last
update. Policies can be swapped at runtime with :meth:`luna.Bot.set_cache_policy`, and the
cache can be cleared per resource, per guild, or entirely.
"""

from __future__ import annotations

from collections.abc import Iterable
from dataclasses import dataclass, field, replace
from typing import Literal, Self

from luna._native import Cache, ResourcePolicy
from luna._native import CachePolicy as NativeCachePolicy
from luna._native import Channel as CachedChannel
from luna._native import Emoji as CachedEmoji
from luna._native import Guild as CachedGuild
from luna._native import Member as CachedMember
from luna._native import Role as CachedRole
from luna._native import User as CachedUser

__all__ = (
    "Cache",
    "CachePolicy",
    "CachedChannel",
    "CachedEmoji",
    "CachedGuild",
    "CachedMember",
    "CachedRole",
    "CachedUser",
    "Limit",
    "Resource",
)

type Resource = Literal["guilds", "channels", "roles", "emojis", "users", "members", "messages", "voice_states"]


@dataclass(frozen=True, slots=True)
class Limit:
    enabled: bool = True
    max_entries: int | None = None
    ttl: float | None = None
    """Seconds after the last update before an entry is dropped."""

    @classmethod
    def off(cls) -> Self:
        return cls(enabled=False)

    @classmethod
    def unbounded(cls) -> Self:
        return cls()

    @classmethod
    def at_most(cls, entries: int, *, ttl: float | None = None) -> Self:
        return cls(max_entries=entries, ttl=ttl)

    def to_native(self) -> ResourcePolicy:
        return ResourcePolicy(self.enabled, self.max_entries, self.ttl)


@dataclass(frozen=True, slots=True)
class CachePolicy:
    guilds: Limit = Limit()
    channels: Limit = Limit()
    roles: Limit = Limit()
    emojis: Limit = Limit()
    users: Limit = Limit.at_most(100_000)
    members: Limit = Limit.at_most(100_000)
    messages: Limit = Limit.at_most(10_000, ttl=3600)
    voice_states: Limit = Limit()
    messages_per_channel: int | None = 50
    member_guilds: frozenset[int] | None = None
    """Only cache members of these guilds. ``None`` caches members everywhere."""
    message_content: bool = True
    """Keep message text in the cache. Turning this off saves the most memory per message."""
    sweep_interval: float = field(default=60.0, kw_only=True)
    """Seconds between sweeps that drop expired entries and return memory to the allocator."""

    @classmethod
    def minimal(cls) -> Self:
        """Guilds, channels and roles only: enough for permission checks."""
        off = Limit.off()
        return cls(
            emojis=off,
            users=off,
            members=off,
            messages=off,
            voice_states=off,
            messages_per_channel=None,
        )

    @classmethod
    def disabled(cls) -> Self:
        off = Limit.off()
        return cls(
            guilds=off,
            channels=off,
            roles=off,
            emojis=off,
            users=off,
            members=off,
            messages=off,
            voice_states=off,
            messages_per_channel=None,
        )

    def only_members_of(self, guild_ids: Iterable[int]) -> Self:
        return replace(self, member_guilds=frozenset(guild_ids))

    def to_native(self) -> NativeCachePolicy:
        return NativeCachePolicy(
            self.guilds.to_native(),
            self.channels.to_native(),
            self.roles.to_native(),
            self.emojis.to_native(),
            self.users.to_native(),
            self.members.to_native(),
            self.messages.to_native(),
            self.voice_states.to_native(),
            self.messages_per_channel,
            set(self.member_guilds) if self.member_guilds is not None else None,
            self.message_content,
        )
