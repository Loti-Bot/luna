# pyright: reportImportCycles=false
# Model methods return and build higher-level resources (User.send returns a Message);
# those imports are type-only or deferred into the method, so nothing cycles at runtime.
from __future__ import annotations

from collections.abc import Sequence
from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING, overload

import msgspec
from msgspec import UNSET, UnsetType

from luna.models._state import client
from luna.models.base import Model, Payload, Snowflake, guild_of, snowflake_id
from luna.models.moderation import BanPayload
from luna.models.permissions import Permissions
from luna.models.user import User

if TYPE_CHECKING:
    from luna.models.components import ActionRow, Component, LayoutComponent
    from luna.models.message import AllowedMentions, Embed, Message
    from luna.rest.route import File

__all__ = ("CurrentMemberEditPayload", "Member", "MemberAddPayload", "MemberEditPayload")


class Member(Model, kw_only=True):
    user: User | None = None
    nick: str | None = None
    avatar: str | None = None
    banner: str | None = None
    roles: list[int] = msgspec.field(default_factory=list[int])
    joined_at: datetime | None = None
    premium_since: datetime | None = None
    deaf: bool = False
    mute: bool = False
    pending: bool = False
    flags: int = 0
    communication_disabled_until: datetime | None = None
    permissions: int | None = None
    """Only present on interactions: the member's permissions in the interaction channel."""
    guild_id: int | None = None
    """Discord only sends this in member events. Luna fills it in from the message, interaction
    or guild the member came with, and for members fetched through REST."""

    @property
    def id(self) -> int:
        if self.user is None:
            raise ValueError("this member payload has no user")
        return self.user.id

    @property
    def mention(self) -> str:
        return f"<@{self.id}>"

    @property
    def display_name(self) -> str:
        if self.nick:
            return self.nick
        return self.user.display_name if self.user else ""

    @property
    def timed_out(self) -> bool:
        until = self.communication_disabled_until
        return until is not None and until > datetime.now(UTC)

    def _guild(self) -> int:
        return guild_of(self.guild_id, "member")

    async def fetch(self) -> Member:
        return await client().get_member(self._guild(), self.id)

    @overload
    async def send(
        self,
        content: str | None = None,
        *,
        embed: Embed | None = None,
        embeds: Sequence[Embed] = (),
        components: Sequence[ActionRow] = (),
        files: Sequence[File] = (),
        allowed_mentions: AllowedMentions | None = None,
    ) -> Message: ...
    @overload
    async def send(
        self,
        *,
        components: Sequence[LayoutComponent],
        files: Sequence[File] = (),
        allowed_mentions: AllowedMentions | None = None,
    ) -> Message: ...
    async def send(
        self,
        content: str | None = None,
        *,
        embed: Embed | None = None,
        embeds: Sequence[Embed] = (),
        components: Sequence[Component] = (),
        files: Sequence[File] = (),
        allowed_mentions: AllowedMentions | None = None,
    ) -> Message:
        """Sends the member a direct message. Fails if they do not accept DMs from the guild."""
        from luna.models.message import compose  # noqa: PLC0415 - message.py imports this module

        if self.user is None:
            raise ValueError("this member payload has no user")
        channel = await self.user.create_dm()
        payload = compose(content, embed=embed, embeds=embeds, components=components, allowed_mentions=allowed_mentions)
        return await client().send_message(channel.id, payload, files)

    async def edit(
        self,
        *,
        nick: str | UnsetType | None = UNSET,
        roles: Sequence[Snowflake] | UnsetType = UNSET,
        mute: bool | UnsetType = UNSET,
        deaf: bool | UnsetType = UNSET,
        channel: Snowflake | UnsetType | None = UNSET,
        communication_disabled_until: datetime | UnsetType | None = UNSET,
        flags: int | UnsetType = UNSET,
        reason: str | None = None,
    ) -> Member:
        """Arguments left out are unchanged. ``nick=None`` resets the nickname, ``channel=None``
        disconnects the member from voice and ``roles`` replaces every role."""
        payload = MemberEditPayload(
            nick=nick,
            roles=UNSET if isinstance(roles, UnsetType) else [snowflake_id(r) for r in roles],
            mute=mute,
            deaf=deaf,
            channel_id=channel if channel is None or isinstance(channel, UnsetType) else snowflake_id(channel),
            communication_disabled_until=communication_disabled_until,
            flags=flags,
        )
        return await client().edit_member(self._guild(), self.id, payload, reason=reason)

    async def timeout(self, duration: timedelta | datetime, *, reason: str | None = None) -> Member:
        """Times the member out for ``duration``, or until a datetime. Discord caps it at 28 days."""
        until = datetime.now(UTC) + duration if isinstance(duration, timedelta) else duration
        return await self.edit(communication_disabled_until=until, reason=reason)

    async def remove_timeout(self, *, reason: str | None = None) -> Member:
        return await self.edit(communication_disabled_until=None, reason=reason)

    async def move_to(self, channel: Snowflake | None, *, reason: str | None = None) -> Member:
        """Moves the member to another voice channel; ``None`` disconnects them."""
        return await self.edit(channel=channel, reason=reason)

    async def add_role(self, role: Snowflake, *, reason: str | None = None) -> None:
        await client().add_member_role(self._guild(), self.id, snowflake_id(role), reason=reason)

    async def remove_role(self, role: Snowflake, *, reason: str | None = None) -> None:
        await client().remove_member_role(self._guild(), self.id, snowflake_id(role), reason=reason)

    async def kick(self, *, reason: str | None = None) -> None:
        await client().kick_member(self._guild(), self.id, reason=reason)

    async def ban(self, *, delete_message_seconds: int | UnsetType = UNSET, reason: str | None = None) -> None:
        """``delete_message_seconds`` removes their messages from that window, up to 7 days."""
        payload = BanPayload(delete_message_seconds=delete_message_seconds)
        await client().ban(self._guild(), self.id, payload, reason=reason)

    async def unban(self, *, reason: str | None = None) -> None:
        await client().unban(self._guild(), self.id, reason=reason)

    async def fetch_permissions(self) -> Permissions:
        """Guild-level permissions: the member's roles combined with ``@everyone``."""
        return await client().get_member_permissions(self._guild(), self.id)


class MemberAddPayload(Payload, kw_only=True):
    """Body of Add Guild Member. ``access_token`` needs the ``guilds.join`` scope for the bot's app."""

    access_token: str
    nick: str | UnsetType = UNSET
    roles: list[int] | UnsetType = UNSET
    mute: bool | UnsetType = UNSET
    deaf: bool | UnsetType = UNSET


class MemberEditPayload(Payload, kw_only=True):
    """Body of Modify Guild Member.

    ``channel_id=None`` disconnects the member from voice; ``communication_disabled_until=None``
    lifts a timeout.
    """

    nick: str | UnsetType | None = UNSET
    roles: list[int] | UnsetType | None = UNSET
    mute: bool | UnsetType | None = UNSET
    deaf: bool | UnsetType | None = UNSET
    channel_id: int | UnsetType | None = UNSET
    communication_disabled_until: datetime | UnsetType | None = UNSET
    flags: int | UnsetType | None = UNSET


class CurrentMemberEditPayload(Payload, kw_only=True):
    """Body of Modify Current Member. Images are data URIs."""

    nick: str | UnsetType | None = UNSET
    banner: str | UnsetType | None = UNSET
    avatar: str | UnsetType | None = UNSET
    bio: str | UnsetType | None = UNSET
