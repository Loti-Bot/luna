"""Social SDK lobbies."""

from __future__ import annotations

from typing import ClassVar

import msgspec
from msgspec import UNSET, UnsetType

from luna.models.base import Model, Payload
from luna.models.channel import Channel
from luna.models.user import User

__all__ = (
    "Lobby",
    "LobbyCreatePayload",
    "LobbyEditPayload",
    "LobbyInvite",
    "LobbyJoinPayload",
    "LobbyMember",
    "LobbyMemberPayload",
    "LobbyMemberUpdate",
    "LobbyMessage",
    "LobbyMessagePayload",
)


class LobbyMember(Model, kw_only=True):
    CAN_LINK_LOBBY: ClassVar[int] = 1 << 0

    id: int
    metadata: dict[str, str] | None = None
    flags: int = 0
    additional_name: str | None = None


class Lobby(Model, kw_only=True):
    id: int
    application_id: int
    metadata: dict[str, str] | None = None
    members: list[LobbyMember] = msgspec.field(default_factory=list[LobbyMember])
    linked_channel: Channel | None = None


class LobbyMemberPayload(Payload, kw_only=True):
    """Metadata keys and values together may be at most 1000 characters."""

    metadata: dict[str, str] | UnsetType | None = UNSET
    flags: int | UnsetType = UNSET
    additional_name: str | UnsetType | None = UNSET


class LobbyMemberUpdate(LobbyMemberPayload, kw_only=True):
    """One entry of Bulk Update Lobby Members, or of the member list when creating a lobby."""

    id: int
    remove_member: bool | UnsetType = UNSET


class LobbyCreatePayload(Payload, kw_only=True):
    metadata: dict[str, str] | UnsetType | None = UNSET
    members: list[LobbyMemberUpdate] | UnsetType = UNSET
    """At most 25."""
    idle_timeout_seconds: int | UnsetType = UNSET


class LobbyEditPayload(LobbyCreatePayload, kw_only=True):
    """``members`` replaces the whole member list."""


class LobbyJoinPayload(Payload, kw_only=True):
    """Body of Create or Join Lobby. Lobbies with the same ``secret`` are the same lobby."""

    secret: str
    idle_timeout_seconds: int | UnsetType = UNSET
    lobby_metadata: dict[str, str] | UnsetType | None = UNSET
    member_metadata: dict[str, str] | UnsetType | None = UNSET


class LobbyMessage(Model, kw_only=True):
    id: int
    type: int
    content: str
    lobby_id: int
    channel_id: int
    author: User
    application_id: int
    flags: int = 0
    metadata: dict[str, str] | None = None
    moderation_metadata: dict[str, str] | None = None


class LobbyMessagePayload(Payload, kw_only=True):
    content: str
    metadata: dict[str, str] | UnsetType | None = UNSET
    flags: int | UnsetType = UNSET


class LobbyInvite(Model, kw_only=True):
    code: str
