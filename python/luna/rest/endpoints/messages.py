"""Messages, reactions, pins, polls and guild message search."""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass
from datetime import datetime
from typing import Literal

import msgspec

from luna.errors import SearchIndexing
from luna.models import Message, MessagePayload, MessageSearch, PartialEmoji, PinList, User
from luna.models.base import Payload
from luna.rest.route import File, Route
from luna.rest.transport import Transport, decoder, query

__all__ = ("MessageEndpoints", "MessageSearchQuery")

_ACCEPTED = 202

type Emoji = str | PartialEmoji
"""A unicode emoji, ``name:id`` for a custom one, or a :class:`PartialEmoji`."""


@dataclass(frozen=True, slots=True, kw_only=True)
class MessageSearchQuery:
    """Filters for :meth:`MessageEndpoints.search_guild_messages`. Unset filters are left out;
    list filters match any of their values."""

    content: str | None = None
    limit: int | None = None
    """1-25, Discord defaults to 25."""
    offset: int | None = None
    max_id: int | None = None
    min_id: int | None = None
    slop: int | None = None
    channel_id: Sequence[int] = ()
    author_type: Sequence[Literal["user", "bot", "webhook", "-user", "-bot", "-webhook"]] = ()
    author_id: Sequence[int] = ()
    mentions: Sequence[int] = ()
    mentions_role_id: Sequence[int] = ()
    mention_everyone: bool | None = None
    replied_to_user_id: Sequence[int] = ()
    replied_to_message_id: Sequence[int] = ()
    pinned: bool | None = None
    has: Sequence[str] = ()
    """``image``, ``sound``, ``video``, ``file``, ``sticker``, ``embed``, ``link``, ``poll``,
    ``snapshot``; prefix with ``-`` to exclude."""
    embed_type: Sequence[str] = ()
    embed_provider: Sequence[str] = ()
    link_hostname: Sequence[str] = ()
    attachment_filename: Sequence[str] = ()
    attachment_extension: Sequence[str] = ()
    sort_by: Literal["timestamp", "relevance"] | None = None
    sort_order: Literal["asc", "desc"] | None = None
    include_nsfw: bool | None = None

    def to_query(self) -> list[tuple[str, str]]:
        pairs = query(
            content=self.content,
            limit=self.limit,
            offset=self.offset,
            max_id=self.max_id,
            min_id=self.min_id,
            slop=self.slop,
            mention_everyone=self.mention_everyone,
            pinned=self.pinned,
            sort_by=self.sort_by,
            sort_order=self.sort_order,
            include_nsfw=self.include_nsfw,
        )
        list_filters: tuple[tuple[str, Sequence[int | str]], ...] = (
            ("channel_id", self.channel_id),
            ("author_type", self.author_type),
            ("author_id", self.author_id),
            ("mentions", self.mentions),
            ("mentions_role_id", self.mentions_role_id),
            ("replied_to_user_id", self.replied_to_user_id),
            ("replied_to_message_id", self.replied_to_message_id),
            ("has", self.has),
            ("embed_type", self.embed_type),
            ("embed_provider", self.embed_provider),
            ("link_hostname", self.link_hostname),
            ("attachment_filename", self.attachment_filename),
            ("attachment_extension", self.attachment_extension),
        )
        # A repeated key means "any of these values".
        pairs.extend((name, str(value)) for name, values in list_filters for value in values)
        return pairs


class _BulkDelete(Payload, kw_only=True):
    messages: list[int]


class _Voters(msgspec.Struct, gc=False):
    users: list[User] = msgspec.field(default_factory=list[User])


_message = decoder(Message)
_messages = decoder(list[Message])
_users = decoder(list[User])
_pins = decoder(PinList)
_search = decoder(MessageSearch)
_voters = decoder(_Voters)


class MessageEndpoints(Transport):
    __slots__: tuple[str, ...] = ()

    async def get_messages(
        self,
        channel_id: int,
        *,
        around: int | None = None,
        before: int | None = None,
        after: int | None = None,
        limit: int | None = None,
    ) -> list[Message]:
        """Newest first. Give at most one of ``around``, ``before`` and ``after``."""
        if sum(anchor is not None for anchor in (around, before, after)) > 1:
            raise ValueError("around, before and after are mutually exclusive")
        route = Route.of("GET", "/channels/{channel_id}/messages", channel_id=channel_id)
        params = query(around=around, before=before, after=after, limit=limit)
        return _messages.decode(await self.raw(route, query=params))

    async def get_message(self, channel_id: int, message_id: int) -> Message:
        return _message.decode(await self.raw(_message_route("GET", channel_id, message_id)))

    async def send_message(self, channel_id: int, payload: MessagePayload, files: Sequence[File] = ()) -> Message:
        route = Route.of("POST", "/channels/{channel_id}/messages", channel_id=channel_id)
        return _message.decode(await self.raw(route, json=payload, files=files))

    async def edit_message(
        self, channel_id: int, message_id: int, payload: MessagePayload, files: Sequence[File] = ()
    ) -> Message:
        """``payload.attachments`` lists the existing attachments to keep."""
        route = _message_route("PATCH", channel_id, message_id)
        return _message.decode(await self.raw(route, json=payload, files=files))

    async def delete_message(self, channel_id: int, message_id: int, *, reason: str | None = None) -> None:
        _ = await self.raw(_message_route("DELETE", channel_id, message_id), reason=reason)

    async def bulk_delete_messages(
        self, channel_id: int, message_ids: Sequence[int], *, reason: str | None = None
    ) -> None:
        """Deletes 2 to 100 messages at once. Discord rejects messages older than two weeks."""
        route = Route.of("POST", "/channels/{channel_id}/messages/bulk-delete", channel_id=channel_id)
        _ = await self.raw(route, json=_BulkDelete(messages=list(message_ids)), reason=reason)

    async def crosspost_message(self, channel_id: int, message_id: int) -> Message:
        """Publishes a message in an announcement channel to the channels following it."""
        route = Route.of(
            "POST",
            "/channels/{channel_id}/messages/{message_id}/crosspost",
            channel_id=channel_id,
            message_id=message_id,
        )
        return _message.decode(await self.raw(route))

    async def add_reaction(self, channel_id: int, message_id: int, emoji: Emoji) -> None:
        route = Route.of(
            "PUT",
            "/channels/{channel_id}/messages/{message_id}/reactions/{emoji}/@me",
            channel_id=channel_id,
            message_id=message_id,
            emoji=_format_emoji(emoji),
        )
        _ = await self.raw(route)

    async def delete_own_reaction(self, channel_id: int, message_id: int, emoji: Emoji) -> None:
        route = Route.of(
            "DELETE",
            "/channels/{channel_id}/messages/{message_id}/reactions/{emoji}/@me",
            channel_id=channel_id,
            message_id=message_id,
            emoji=_format_emoji(emoji),
        )
        _ = await self.raw(route)

    async def delete_user_reaction(self, channel_id: int, message_id: int, emoji: Emoji, user_id: int) -> None:
        route = Route.of(
            "DELETE",
            "/channels/{channel_id}/messages/{message_id}/reactions/{emoji}/{user_id}",
            channel_id=channel_id,
            message_id=message_id,
            emoji=_format_emoji(emoji),
            user_id=user_id,
        )
        _ = await self.raw(route)

    async def get_reactions(
        self,
        channel_id: int,
        message_id: int,
        emoji: Emoji,
        *,
        burst: bool = False,
        after: int | None = None,
        limit: int | None = None,
    ) -> list[User]:
        """Users who reacted with ``emoji``; ``burst=True`` lists super reactions instead."""
        route = _emoji_reactions_route("GET", channel_id, message_id, emoji)
        params = query(type=1 if burst else None, after=after, limit=limit)
        return _users.decode(await self.raw(route, query=params))

    async def delete_all_reactions(self, channel_id: int, message_id: int) -> None:
        route = Route.of(
            "DELETE",
            "/channels/{channel_id}/messages/{message_id}/reactions",
            channel_id=channel_id,
            message_id=message_id,
        )
        _ = await self.raw(route)

    async def delete_all_reactions_for_emoji(self, channel_id: int, message_id: int, emoji: Emoji) -> None:
        _ = await self.raw(_emoji_reactions_route("DELETE", channel_id, message_id, emoji))

    async def get_pins(self, channel_id: int, *, before: datetime | None = None, limit: int | None = None) -> PinList:
        """Newest pin first. Page with ``before`` set to the last item's ``pinned_at``."""
        route = Route.of("GET", "/channels/{channel_id}/messages/pins", channel_id=channel_id)
        return _pins.decode(await self.raw(route, query=query(before=before, limit=limit)))

    async def pin_message(self, channel_id: int, message_id: int, *, reason: str | None = None) -> None:
        _ = await self.raw(_pin_route("PUT", channel_id, message_id), reason=reason)

    async def unpin_message(self, channel_id: int, message_id: int, *, reason: str | None = None) -> None:
        _ = await self.raw(_pin_route("DELETE", channel_id, message_id), reason=reason)

    async def get_answer_voters(
        self,
        channel_id: int,
        message_id: int,
        answer_id: int,
        *,
        after: int | None = None,
        limit: int | None = None,
    ) -> list[User]:
        route = Route.of(
            "GET",
            "/channels/{channel_id}/polls/{message_id}/answers/{answer_id}",
            channel_id=channel_id,
            message_id=message_id,
            answer_id=answer_id,
        )
        return _voters.decode(await self.raw(route, query=query(after=after, limit=limit))).users

    async def end_poll(self, channel_id: int, message_id: int) -> Message:
        route = Route.of(
            "POST",
            "/channels/{channel_id}/polls/{message_id}/expire",
            channel_id=channel_id,
            message_id=message_id,
        )
        return _message.decode(await self.raw(route))

    async def search_guild_messages(self, guild_id: int, search: MessageSearchQuery) -> MessageSearch:
        """Raises :class:`~luna.errors.SearchIndexing` while Discord is still indexing the guild."""
        route = Route.of("GET", "/guilds/{guild_id}/messages/search", guild_id=guild_id)
        response = await self.request(route, query=search.to_query())
        if response.status == _ACCEPTED:
            raise SearchIndexing(response.body)
        return _search.decode(response.body)


def _format_emoji(emoji: Emoji) -> str:
    if isinstance(emoji, str):
        return emoji
    if emoji.id is None:
        return emoji.name or ""
    return f"{emoji.name}:{emoji.id}"


def _message_route(method: str, channel_id: int, message_id: int) -> Route:
    return Route.of(
        method,
        "/channels/{channel_id}/messages/{message_id}",
        channel_id=channel_id,
        message_id=message_id,
    )


def _emoji_reactions_route(method: str, channel_id: int, message_id: int, emoji: Emoji) -> Route:
    return Route.of(
        method,
        "/channels/{channel_id}/messages/{message_id}/reactions/{emoji}",
        channel_id=channel_id,
        message_id=message_id,
        emoji=_format_emoji(emoji),
    )


def _pin_route(method: str, channel_id: int, message_id: int) -> Route:
    return Route.of(
        method,
        "/channels/{channel_id}/messages/pins/{message_id}",
        channel_id=channel_id,
        message_id=message_id,
    )
