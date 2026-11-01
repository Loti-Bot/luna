from __future__ import annotations

import msgspec

from luna.models.base import Model, Payload

__all__ = ("ApplicationCommand", "CommandPermission", "CommandPermissionsPayload", "GuildCommandPermissions")


class ApplicationCommand(Model, kw_only=True):
    id: int
    application_id: int
    name: str
    description: str = ""
    type: int = 1
    guild_id: int | None = None
    version: int = 0
    options: list[msgspec.Raw] = msgspec.field(default_factory=list[msgspec.Raw])
    default_member_permissions: int | None = None
    nsfw: bool = False
    integration_types: list[int] = msgspec.field(default_factory=list[int])
    contexts: list[int] | None = None
    name_localizations: dict[str, str] | None = None
    description_localizations: dict[str, str] | None = None


class CommandPermission(Model, kw_only=True):
    """``type`` is 1 for a role, 2 for a user, 3 for a channel. ``id`` may be a guild-wide constant:
    the guild id stands for ``@everyone``, ``guild_id - 1`` for all channels."""

    id: int
    type: int
    permission: bool


class GuildCommandPermissions(Model, kw_only=True):
    id: int
    """The command id, or the application id for permissions that apply to every command."""
    application_id: int
    guild_id: int
    permissions: list[CommandPermission] = msgspec.field(default_factory=list[CommandPermission])


class CommandPermissionsPayload(Payload, kw_only=True):
    permissions: list[CommandPermission]
