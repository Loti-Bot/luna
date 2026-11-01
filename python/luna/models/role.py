from __future__ import annotations

import msgspec
from msgspec import UNSET, UnsetType

from luna.models._state import client
from luna.models.base import Model, Payload, guild_of

__all__ = ("Role", "RoleColors", "RolePayload", "RolePositionPayload", "RoleTags")


class RoleColors(Model, kw_only=True):
    """``secondary_color`` and ``tertiary_color`` make a gradient or holographic role."""

    primary_color: int
    secondary_color: int | None = None
    tertiary_color: int | None = None


class RoleTags(Model, kw_only=True):
    bot_id: int | None = None
    integration_id: int | None = None
    subscription_listing_id: int | None = None
    # Discord sends these boolean tags as a key whose value is null, and leaves the key out
    # otherwise. ``X | None`` cannot tell the two apart; an empty Raw default can.
    _premium_subscriber: msgspec.Raw = msgspec.field(default=msgspec.Raw(), name="premium_subscriber")
    _available_for_purchase: msgspec.Raw = msgspec.field(default=msgspec.Raw(), name="available_for_purchase")
    _guild_connections: msgspec.Raw = msgspec.field(default=msgspec.Raw(), name="guild_connections")

    @property
    def premium_subscriber(self) -> bool:
        return bool(self._premium_subscriber)

    @property
    def available_for_purchase(self) -> bool:
        return bool(self._available_for_purchase)

    @property
    def guild_connections(self) -> bool:
        return bool(self._guild_connections)


class Role(Model, kw_only=True):
    id: int
    name: str = ""
    color: int = 0
    colors: RoleColors | None = None
    position: int = 0
    permissions: int = 0
    hoist: bool = False
    managed: bool = False
    mentionable: bool = False
    icon: str | None = None
    unicode_emoji: str | None = None
    tags: RoleTags | None = None
    flags: int = 0
    guild_id: int | None = None
    """Not part of Discord's role object. Luna fills it in from the guild or event the role
    came with, and for roles fetched through REST."""

    @property
    def mention(self) -> str:
        return f"<@&{self.id}>"

    def _guild(self) -> int:
        return guild_of(self.guild_id, "role")

    async def edit(self, payload: RolePayload, *, reason: str | None = None) -> Role:
        return await client().edit_role(self._guild(), self.id, payload, reason=reason)

    async def delete(self, *, reason: str | None = None) -> None:
        await client().delete_role(self._guild(), self.id, reason=reason)


class RolePayload(Payload, kw_only=True):
    """Body of Create Guild Role and Modify Guild Role. Every field is optional."""

    name: str | UnsetType = UNSET
    permissions: str | UnsetType = UNSET
    """Bitfield as a decimal string, e.g. ``str(int(Permissions.SEND_MESSAGES | Permissions.VIEW_CHANNEL))``."""
    colors: RoleColors | UnsetType = UNSET
    hoist: bool | UnsetType = UNSET
    icon: str | UnsetType | None = UNSET
    unicode_emoji: str | UnsetType | None = UNSET
    mentionable: bool | UnsetType = UNSET


class RolePositionPayload(Payload, kw_only=True):
    id: int
    position: int | UnsetType | None = UNSET
