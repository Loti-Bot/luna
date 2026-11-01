from __future__ import annotations

from msgspec import UNSET, UnsetType

from luna.models import Channel, ChannelEditPayload, FollowedChannel, ThreadEditPayload
from luna.models.base import Payload
from luna.models.permissions import Permissions
from luna.rest.endpoints._shared import decode_permissions
from luna.rest.route import Route
from luna.rest.transport import Transport, decoder, query

__all__ = ("ChannelEndpoints",)


class _Overwrite(Payload, kw_only=True):
    type: int
    allow: str | UnsetType = UNSET
    deny: str | UnsetType = UNSET


class _Follow(Payload, kw_only=True):
    webhook_channel_id: int


class _Recipient(Payload, kw_only=True):
    access_token: str
    nick: str | UnsetType = UNSET


class _VoiceStatus(Payload, kw_only=True):
    status: str | None


_channel = decoder(Channel)
_followed = decoder(FollowedChannel)


class ChannelEndpoints(Transport):
    __slots__: tuple[str, ...] = ()

    async def get_channel(self, channel_id: int) -> Channel:
        return _channel.decode(await self.raw(Route.of("GET", "/channels/{channel_id}", channel_id=channel_id)))

    async def edit_channel(
        self, channel_id: int, payload: ChannelEditPayload | ThreadEditPayload, *, reason: str | None = None
    ) -> Channel:
        route = Route.of("PATCH", "/channels/{channel_id}", channel_id=channel_id)
        return _channel.decode(await self.raw(route, json=payload, reason=reason))

    async def delete_channel(self, channel_id: int, *, reason: str | None = None) -> Channel:
        """Deletes a guild channel or thread, or closes a DM. Returns the channel as it was."""
        route = Route.of("DELETE", "/channels/{channel_id}", channel_id=channel_id)
        return _channel.decode(await self.raw(route, reason=reason))

    async def edit_channel_permissions(
        self,
        channel_id: int,
        overwrite_id: int,
        *,
        type: int,  # noqa: A002 - Discord's field name
        allow: Permissions | None = None,
        deny: Permissions | None = None,
        reason: str | None = None,
    ) -> None:
        """Sets the overwrite for a role (``type=0``) or member (``type=1``)."""
        route = Route.of(
            "PUT",
            "/channels/{channel_id}/permissions/{overwrite_id}",
            channel_id=channel_id,
            overwrite_id=overwrite_id,
        )
        payload = _Overwrite(
            type=type,
            allow=str(int(allow)) if allow is not None else UNSET,
            deny=str(int(deny)) if deny is not None else UNSET,
        )
        _ = await self.raw(route, json=payload, reason=reason)

    async def delete_channel_permission(self, channel_id: int, overwrite_id: int, *, reason: str | None = None) -> None:
        route = Route.of(
            "DELETE",
            "/channels/{channel_id}/permissions/{overwrite_id}",
            channel_id=channel_id,
            overwrite_id=overwrite_id,
        )
        _ = await self.raw(route, reason=reason)

    async def get_channel_member_permissions(
        self, channel_id: int, user_id: int, *, implicit: bool | None = None
    ) -> Permissions:
        """The member's permissions in the channel, computed by Discord from roles and overwrites."""
        route = Route.of(
            "GET",
            "/channels/{channel_id}/permissions/member/{user_id}",
            channel_id=channel_id,
            user_id=user_id,
        )
        return decode_permissions(await self.raw(route, query=query(implicit=implicit)))

    async def get_channel_role_permissions(
        self, channel_id: int, role_id: int, *, implicit: bool | None = None
    ) -> Permissions:
        """What the role and ``@everyone`` grant in the channel, ignoring other roles."""
        route = Route.of(
            "GET",
            "/channels/{channel_id}/permissions/role/{role_id}",
            channel_id=channel_id,
            role_id=role_id,
        )
        return decode_permissions(await self.raw(route, query=query(implicit=implicit)))

    async def follow_announcement_channel(
        self, channel_id: int, webhook_channel_id: int, *, reason: str | None = None
    ) -> FollowedChannel:
        route = Route.of("POST", "/channels/{channel_id}/followers", channel_id=channel_id)
        body = await self.raw(route, json=_Follow(webhook_channel_id=webhook_channel_id), reason=reason)
        return _followed.decode(body)

    async def trigger_typing(self, channel_id: int) -> None:
        _ = await self.raw(Route.of("POST", "/channels/{channel_id}/typing", channel_id=channel_id))

    async def add_group_dm_recipient(
        self, channel_id: int, user_id: int, access_token: str, *, nick: str | None = None
    ) -> None:
        """``access_token`` is the user's, granted with the ``gdm.join`` scope."""
        route = Route.of("PUT", "/channels/{channel_id}/recipients/{user_id}", channel_id=channel_id, user_id=user_id)
        payload = _Recipient(access_token=access_token, nick=nick if nick is not None else UNSET)
        _ = await self.raw(route, json=payload)

    async def remove_group_dm_recipient(self, channel_id: int, user_id: int) -> None:
        route = Route.of(
            "DELETE", "/channels/{channel_id}/recipients/{user_id}", channel_id=channel_id, user_id=user_id
        )
        _ = await self.raw(route)

    async def set_voice_channel_status(self, channel_id: int, status: str | None, *, reason: str | None = None) -> None:
        """Up to 500 characters; ``None`` clears the status."""
        route = Route.of("PUT", "/channels/{channel_id}/voice-status", channel_id=channel_id)
        _ = await self.raw(route, json=_VoiceStatus(status=status), reason=reason)
