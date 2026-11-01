# pyright: reportImportCycles=false
# Model methods return and build higher-level resources (User.send returns a Message);
# those imports are type-only or deferred into the method, so nothing cycles at runtime.
from __future__ import annotations

from collections.abc import Sequence
from datetime import datetime
from typing import TYPE_CHECKING, overload

import msgspec
from msgspec import UNSET, UnsetType

from luna.models._state import client
from luna.models.base import Model, Payload, Snowflake, snowflake_id
from luna.models.member import Member
from luna.models.user import User

if TYPE_CHECKING:
    from luna.models.components import ActionRow, Component, LayoutComponent
    from luna.models.invite import Invite, InviteCreatePayload
    from luna.models.message import AllowedMentions, Embed, Message, PinList
    from luna.models.permissions import Permissions
    from luna.models.thread import ThreadEditPayload
    from luna.models.webhook import Webhook
    from luna.rest.route import File

__all__ = (
    "Channel",
    "ChannelCreatePayload",
    "ChannelEditPayload",
    "ChannelPositionPayload",
    "DefaultReaction",
    "FollowedChannel",
    "ForumTag",
    "OverwritePayload",
    "PartialChannel",
    "PermissionOverwrite",
    "ThreadMember",
    "ThreadMetadata",
)


_PUBLIC_THREAD = 11
_PRIVATE_THREAD = 12


class PartialChannel(Model, kw_only=True):
    id: int
    type: int = 0
    name: str | None = None
    guild_id: int | None = None
    parent_id: int | None = None
    permissions: int | None = None

    @property
    def mention(self) -> str:
        return f"<#{self.id}>"

    async def fetch(self) -> Channel:
        return await client().get_channel(self.id)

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
        reply_to: Snowflake | None = None,
        tts: bool = False,
    ) -> Message: ...
    @overload
    async def send(
        self,
        *,
        components: Sequence[LayoutComponent],
        files: Sequence[File] = (),
        allowed_mentions: AllowedMentions | None = None,
        reply_to: Snowflake | None = None,
        tts: bool = False,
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
        reply_to: Snowflake | None = None,
        tts: bool = False,
    ) -> Message:
        from luna.models.message import MessageReference, compose  # noqa: PLC0415 - message.py imports this module

        reference = MessageReference(message_id=snowflake_id(reply_to), channel_id=self.id) if reply_to else UNSET
        payload = compose(
            content,
            embed=embed,
            embeds=embeds,
            components=components,
            allowed_mentions=allowed_mentions,
            tts=tts,
            reference=reference,
        )
        return await client().send_message(self.id, payload, files)

    async def fetch_message(self, message_id: int) -> Message:
        return await client().get_message(self.id, message_id)

    async def fetch_messages(
        self,
        *,
        around: int | None = None,
        before: int | None = None,
        after: int | None = None,
        limit: int | None = None,
    ) -> list[Message]:
        """Newest first. Give at most one of ``around``, ``before`` and ``after``."""
        return await client().get_messages(self.id, around=around, before=before, after=after, limit=limit)

    async def delete_messages(self, messages: Sequence[Snowflake], *, reason: str | None = None) -> None:
        """Deletes 2 to 100 messages at once. Discord rejects messages older than two weeks."""
        await client().bulk_delete_messages(self.id, [snowflake_id(m) for m in messages], reason=reason)

    async def fetch_pins(self, *, before: datetime | None = None, limit: int | None = None) -> PinList:
        return await client().get_pins(self.id, before=before, limit=limit)

    async def trigger_typing(self) -> None:
        await client().trigger_typing(self.id)

    async def edit(self, payload: ChannelEditPayload | ThreadEditPayload, *, reason: str | None = None) -> Channel:
        return await client().edit_channel(self.id, payload, reason=reason)

    async def delete(self, *, reason: str | None = None) -> Channel:
        """Deletes a guild channel or thread, or closes a DM."""
        return await client().delete_channel(self.id, reason=reason)

    async def set_permissions(
        self,
        target: Snowflake,
        *,
        type: int,  # noqa: A002 - Discord's field name
        allow: Permissions | None = None,
        deny: Permissions | None = None,
        reason: str | None = None,
    ) -> None:
        """Sets the overwrite for a role (``type=0``) or member (``type=1``)."""
        await client().edit_channel_permissions(
            self.id, snowflake_id(target), type=type, allow=allow, deny=deny, reason=reason
        )

    async def delete_permissions(self, target: Snowflake, *, reason: str | None = None) -> None:
        await client().delete_channel_permission(self.id, snowflake_id(target), reason=reason)

    async def create_invite(self, payload: InviteCreatePayload | None = None, *, reason: str | None = None) -> Invite:
        return await client().create_channel_invite(self.id, payload, reason=reason)

    async def fetch_invites(self) -> list[Invite]:
        return await client().get_channel_invites(self.id)

    async def create_thread(
        self,
        name: str,
        *,
        private: bool = False,
        invitable: bool | UnsetType = UNSET,
        auto_archive_duration: int | UnsetType = UNSET,
        rate_limit_per_user: int | UnsetType | None = UNSET,
        reason: str | None = None,
    ) -> Channel:
        """Starts a thread with no starter message; use :meth:`Message.create_thread` for one on a message."""
        from luna.models.thread import ThreadCreatePayload  # noqa: PLC0415 - thread.py imports this module

        payload = ThreadCreatePayload(
            name=name,
            type=_PRIVATE_THREAD if private else _PUBLIC_THREAD,
            invitable=invitable,
            auto_archive_duration=auto_archive_duration,
            rate_limit_per_user=rate_limit_per_user,
        )
        return await client().start_thread(self.id, payload, reason=reason)

    async def join_thread(self) -> None:
        await client().join_thread(self.id)

    async def leave_thread(self) -> None:
        await client().leave_thread(self.id)

    async def add_thread_member(self, user: Snowflake) -> None:
        await client().add_thread_member(self.id, snowflake_id(user))

    async def remove_thread_member(self, user: Snowflake) -> None:
        await client().remove_thread_member(self.id, snowflake_id(user))

    async def create_webhook(
        self, name: str, *, avatar: str | UnsetType | None = UNSET, reason: str | None = None
    ) -> Webhook:
        """``avatar`` is a data URI; see :func:`~luna.models.data_uri`."""
        from luna.models.webhook import WebhookCreatePayload  # noqa: PLC0415 - avoids an import cycle

        payload = WebhookCreatePayload(name=name, avatar=avatar)
        return await client().create_webhook(self.id, payload, reason=reason)

    async def fetch_webhooks(self) -> list[Webhook]:
        return await client().get_channel_webhooks(self.id)


class PermissionOverwrite(Model, kw_only=True):
    id: int
    type: int
    """0 for a role, 1 for a member."""
    allow: int = 0
    deny: int = 0


class OverwritePayload(Payload, kw_only=True):
    """A permission overwrite to set. ``allow`` and ``deny`` are bitfields as decimal strings."""

    id: int
    type: int
    allow: str | UnsetType = UNSET
    deny: str | UnsetType = UNSET


class ForumTag(Model, kw_only=True):
    """Leave ``id`` unset when creating a tag; Discord assigns it."""

    id: int | UnsetType = UNSET
    name: str
    moderated: bool = False
    emoji_id: int | None = None
    emoji_name: str | None = None


class DefaultReaction(Model, kw_only=True):
    emoji_id: int | None = None
    emoji_name: str | None = None


class ThreadMetadata(Model, kw_only=True):
    archived: bool = False
    auto_archive_duration: int = 0
    archive_timestamp: datetime | None = None
    locked: bool = False
    invitable: bool | None = None
    create_timestamp: datetime | None = None


class ThreadMember(Model, kw_only=True):
    id: int | None = None
    """The thread's id. Left out when the member arrives inside a thread object."""
    user_id: int | None = None
    join_timestamp: datetime | None = None
    flags: int = 0
    member: Member | None = None


class Channel(PartialChannel, kw_only=True):
    """A full channel object, as returned by the channel endpoints."""

    position: int | None = None
    permission_overwrites: list[PermissionOverwrite] = msgspec.field(default_factory=list[PermissionOverwrite])
    topic: str | None = None
    nsfw: bool = False
    last_message_id: int | None = None
    bitrate: int | None = None
    user_limit: int | None = None
    rate_limit_per_user: int = 0
    recipients: list[User] = msgspec.field(default_factory=list[User])
    icon: str | None = None
    owner_id: int | None = None
    application_id: int | None = None
    managed: bool = False
    last_pin_timestamp: datetime | None = None
    rtc_region: str | None = None
    video_quality_mode: int | None = None
    message_count: int | None = None
    member_count: int | None = None
    thread_metadata: ThreadMetadata | None = None
    member: ThreadMember | None = None
    """For threads the current user joined, when fetched through Get Channel."""
    default_auto_archive_duration: int | None = None
    flags: int = 0
    total_message_sent: int | None = None
    available_tags: list[ForumTag] = msgspec.field(default_factory=list[ForumTag])
    applied_tags: list[int] = msgspec.field(default_factory=list[int])
    default_reaction_emoji: DefaultReaction | None = None
    default_thread_rate_limit_per_user: int | None = None
    default_sort_order: int | None = None
    default_forum_layout: int | None = None


class ChannelCreatePayload(Payload, kw_only=True):
    """Body of Create Guild Channel."""

    name: str
    type: int | UnsetType = UNSET
    topic: str | UnsetType | None = UNSET
    bitrate: int | UnsetType | None = UNSET
    user_limit: int | UnsetType | None = UNSET
    rate_limit_per_user: int | UnsetType | None = UNSET
    position: int | UnsetType | None = UNSET
    permission_overwrites: list[OverwritePayload] | UnsetType = UNSET
    parent_id: int | UnsetType | None = UNSET
    nsfw: bool | UnsetType = UNSET
    rtc_region: str | UnsetType | None = UNSET
    video_quality_mode: int | UnsetType | None = UNSET
    default_auto_archive_duration: int | UnsetType | None = UNSET
    default_reaction_emoji: DefaultReaction | UnsetType | None = UNSET
    available_tags: list[ForumTag] | UnsetType = UNSET
    default_sort_order: int | UnsetType | None = UNSET
    default_forum_layout: int | UnsetType = UNSET
    default_thread_rate_limit_per_user: int | UnsetType = UNSET
    flags: int | UnsetType = UNSET


class ChannelEditPayload(Payload, kw_only=True):
    """Body of Modify Channel for a guild channel or a group DM (``name`` and ``icon`` only)."""

    name: str | UnsetType = UNSET
    icon: str | UnsetType = UNSET
    type: int | UnsetType = UNSET
    position: int | UnsetType | None = UNSET
    topic: str | UnsetType | None = UNSET
    nsfw: bool | UnsetType | None = UNSET
    rate_limit_per_user: int | UnsetType | None = UNSET
    bitrate: int | UnsetType | None = UNSET
    user_limit: int | UnsetType | None = UNSET
    permission_overwrites: list[OverwritePayload] | UnsetType | None = UNSET
    parent_id: int | UnsetType | None = UNSET
    rtc_region: str | UnsetType | None = UNSET
    video_quality_mode: int | UnsetType | None = UNSET
    default_auto_archive_duration: int | UnsetType | None = UNSET
    flags: int | UnsetType = UNSET
    available_tags: list[ForumTag] | UnsetType = UNSET
    default_reaction_emoji: DefaultReaction | UnsetType | None = UNSET
    default_thread_rate_limit_per_user: int | UnsetType = UNSET
    default_sort_order: int | UnsetType | None = UNSET
    default_forum_layout: int | UnsetType = UNSET


class ChannelPositionPayload(Payload, kw_only=True):
    """One entry of Modify Guild Channel Positions. At most one entry may change ``parent_id``."""

    id: int
    position: int | UnsetType | None = UNSET
    lock_permissions: bool | UnsetType | None = UNSET
    parent_id: int | UnsetType | None = UNSET


class FollowedChannel(Model, kw_only=True):
    channel_id: int
    webhook_id: int
