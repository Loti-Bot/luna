"""Social SDK lobbies. Discord splits these routes between the bot token and the player's own
OAuth2 token (``sdk.social_layer`` scope), hence the two classes."""

from __future__ import annotations

from collections.abc import Mapping, Sequence

import msgspec
from msgspec import UNSET, UnsetType

from luna.models import (
    Lobby,
    LobbyCreatePayload,
    LobbyEditPayload,
    LobbyInvite,
    LobbyJoinPayload,
    LobbyMember,
    LobbyMemberPayload,
    LobbyMemberUpdate,
    LobbyMessage,
    LobbyMessagePayload,
)
from luna.models.base import Payload
from luna.rest.route import Route
from luna.rest.transport import Transport, decoder, query

__all__ = ("LobbyEndpoints", "LobbyUserEndpoints")


class _ChannelLink(Payload, kw_only=True):
    channel_id: int | UnsetType = UNSET


_lobby = decoder(Lobby)
_member = decoder(LobbyMember)
_members = decoder(list[LobbyMember])
_message = decoder(LobbyMessage)
_messages = decoder(list[LobbyMessage])
_invite = decoder(LobbyInvite)


class LobbyEndpoints(Transport):
    __slots__: tuple[str, ...] = ()

    async def create_lobby(self, payload: LobbyCreatePayload) -> Lobby:
        return _lobby.decode(await self.raw(Route.of("POST", "/lobbies"), json=payload))

    async def get_lobby(self, lobby_id: int) -> Lobby:
        return _lobby.decode(await self.raw(Route.of("GET", "/lobbies/{lobby_id}", lobby_id=lobby_id)))

    async def edit_lobby(self, lobby_id: int, payload: LobbyEditPayload) -> Lobby:
        route = Route.of("PATCH", "/lobbies/{lobby_id}", lobby_id=lobby_id)
        return _lobby.decode(await self.raw(route, json=payload))

    async def delete_lobby(self, lobby_id: int) -> None:
        _ = await self.raw(Route.of("DELETE", "/lobbies/{lobby_id}", lobby_id=lobby_id))

    async def add_lobby_member(
        self, lobby_id: int, user_id: int, payload: LobbyMemberPayload | None = None
    ) -> LobbyMember:
        """Adds a member, or updates one already in the lobby."""
        route = Route.of("PUT", "/lobbies/{lobby_id}/members/{user_id}", lobby_id=lobby_id, user_id=user_id)
        return _member.decode(await self.raw(route, json=payload or LobbyMemberPayload()))

    async def remove_lobby_member(self, lobby_id: int, user_id: int) -> None:
        route = Route.of("DELETE", "/lobbies/{lobby_id}/members/{user_id}", lobby_id=lobby_id, user_id=user_id)
        _ = await self.raw(route)

    async def bulk_update_lobby_members(self, lobby_id: int, members: Sequence[LobbyMemberUpdate]) -> list[LobbyMember]:
        """Upserts or removes up to 25 members. Removed members are left out of the result."""
        route = Route.of("POST", "/lobbies/{lobby_id}/members/bulk", lobby_id=lobby_id)
        return _members.decode(await self.raw(route, json=list(members)))

    async def set_lobby_message_moderation_metadata(
        self, lobby_id: int, message_id: int, metadata: Mapping[str, str]
    ) -> None:
        """Records a moderation decision on a message: up to 5 free-form keys."""
        route = Route.of(
            "PUT",
            "/lobbies/{lobby_id}/messages/{message_id}/moderation-metadata",
            lobby_id=lobby_id,
            message_id=message_id,
        )
        _ = await self.raw(route, json=msgspec.json.encode(dict(metadata)))

    async def create_lobby_invite_for_user(self, lobby_id: int, user_id: int) -> LobbyInvite:
        """An invite to the lobby's linked channel for ``user_id``."""
        route = Route.of("POST", "/lobbies/{lobby_id}/members/{user_id}/invites", lobby_id=lobby_id, user_id=user_id)
        return _invite.decode(await self.raw(route))


class LobbyUserEndpoints(Transport):
    __slots__: tuple[str, ...] = ()

    async def join_lobby(self, payload: LobbyJoinPayload) -> Lobby:
        """Joins the lobby with ``payload.secret``, creating it if it does not exist."""
        return _lobby.decode(await self.raw(Route.of("PUT", "/lobbies"), json=payload))

    async def leave_lobby(self, lobby_id: int) -> None:
        _ = await self.raw(Route.of("DELETE", "/lobbies/{lobby_id}/members/@me", lobby_id=lobby_id))

    async def link_lobby_channel(self, lobby_id: int, channel_id: int | None) -> Lobby:
        """Links a guild text channel to the lobby, or unlinks it with ``None``. The user needs
        the ``CAN_LINK_LOBBY`` member flag."""
        route = Route.of("PATCH", "/lobbies/{lobby_id}/channel-linking", lobby_id=lobby_id)
        payload = _ChannelLink(channel_id=channel_id if channel_id is not None else UNSET)
        return _lobby.decode(await self.raw(route, json=payload))

    async def send_lobby_message(self, lobby_id: int, payload: LobbyMessagePayload) -> LobbyMessage:
        route = Route.of("POST", "/lobbies/{lobby_id}/messages", lobby_id=lobby_id)
        return _message.decode(await self.raw(route, json=payload))

    async def get_lobby_messages(self, lobby_id: int, *, limit: int | None = None) -> list[LobbyMessage]:
        """The most recent messages, 1-200 (Discord defaults to 50)."""
        route = Route.of("GET", "/lobbies/{lobby_id}/messages", lobby_id=lobby_id)
        return _messages.decode(await self.raw(route, query=query(limit=limit)))

    async def create_lobby_invite(self, lobby_id: int) -> LobbyInvite:
        """An invite to the lobby's linked channel for the current user."""
        route = Route.of("POST", "/lobbies/{lobby_id}/members/@me/invites", lobby_id=lobby_id)
        return _invite.decode(await self.raw(route))
