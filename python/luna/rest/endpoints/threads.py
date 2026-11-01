from __future__ import annotations

from collections.abc import Sequence
from datetime import datetime

from luna.models import (
    Channel,
    ForumThread,
    ForumThreadCreatePayload,
    ThreadCreatePayload,
    ThreadFromMessagePayload,
    ThreadList,
    ThreadMember,
)
from luna.rest.route import File, Route
from luna.rest.transport import Transport, decoder, query

__all__ = ("ThreadEndpoints",)

_channel = decoder(Channel)
_forum_thread = decoder(ForumThread)
_thread_list = decoder(ThreadList)
_member = decoder(ThreadMember)
_members = decoder(list[ThreadMember])


class ThreadEndpoints(Transport):
    __slots__: tuple[str, ...] = ()

    async def start_thread_from_message(
        self, channel_id: int, message_id: int, payload: ThreadFromMessagePayload, *, reason: str | None = None
    ) -> Channel:
        route = Route.of(
            "POST",
            "/channels/{channel_id}/messages/{message_id}/threads",
            channel_id=channel_id,
            message_id=message_id,
        )
        return _channel.decode(await self.raw(route, json=payload, reason=reason))

    async def start_thread(
        self, channel_id: int, payload: ThreadCreatePayload, *, reason: str | None = None
    ) -> Channel:
        """Starts a thread with no starter message. Pass ``type`` explicitly: Discord defaults to private."""
        route = Route.of("POST", "/channels/{channel_id}/threads", channel_id=channel_id)
        return _channel.decode(await self.raw(route, json=payload, reason=reason))

    async def start_forum_thread(
        self,
        channel_id: int,
        payload: ForumThreadCreatePayload,
        files: Sequence[File] = (),
        *,
        reason: str | None = None,
    ) -> ForumThread:
        """Creates a post in a forum or media channel."""
        route = Route.of("POST", "/channels/{channel_id}/threads", channel_id=channel_id)
        return _forum_thread.decode(await self.raw(route, json=payload, files=files, reason=reason))

    async def join_thread(self, channel_id: int) -> None:
        _ = await self.raw(Route.of("PUT", "/channels/{channel_id}/thread-members/@me", channel_id=channel_id))

    async def leave_thread(self, channel_id: int) -> None:
        _ = await self.raw(Route.of("DELETE", "/channels/{channel_id}/thread-members/@me", channel_id=channel_id))

    async def add_thread_member(self, channel_id: int, user_id: int) -> None:
        _ = await self.raw(_thread_member_route("PUT", channel_id, user_id))

    async def remove_thread_member(self, channel_id: int, user_id: int) -> None:
        _ = await self.raw(_thread_member_route("DELETE", channel_id, user_id))

    async def get_thread_member(
        self, channel_id: int, user_id: int, *, with_member: bool | None = None
    ) -> ThreadMember:
        route = _thread_member_route("GET", channel_id, user_id)
        return _member.decode(await self.raw(route, query=query(with_member=with_member)))

    async def list_thread_members(
        self,
        channel_id: int,
        *,
        with_member: bool | None = None,
        after: int | None = None,
        limit: int | None = None,
    ) -> list[ThreadMember]:
        """Paginated (``after``/``limit``) only when ``with_member`` is true."""
        route = Route.of("GET", "/channels/{channel_id}/thread-members", channel_id=channel_id)
        params = query(with_member=with_member, after=after, limit=limit)
        return _members.decode(await self.raw(route, query=params))

    async def list_public_archived_threads(
        self, channel_id: int, *, before: datetime | None = None, limit: int | None = None
    ) -> ThreadList:
        route = Route.of("GET", "/channels/{channel_id}/threads/archived/public", channel_id=channel_id)
        return _thread_list.decode(await self.raw(route, query=query(before=before, limit=limit)))

    async def list_private_archived_threads(
        self, channel_id: int, *, before: datetime | None = None, limit: int | None = None
    ) -> ThreadList:
        route = Route.of("GET", "/channels/{channel_id}/threads/archived/private", channel_id=channel_id)
        return _thread_list.decode(await self.raw(route, query=query(before=before, limit=limit)))

    async def list_joined_private_archived_threads(
        self, channel_id: int, *, before: int | None = None, limit: int | None = None
    ) -> ThreadList:
        """``before`` is a thread id here, not a timestamp."""
        route = Route.of("GET", "/channels/{channel_id}/users/@me/threads/archived/private", channel_id=channel_id)
        return _thread_list.decode(await self.raw(route, query=query(before=before, limit=limit)))

    async def list_active_guild_threads(self, guild_id: int) -> ThreadList:
        route = Route.of("GET", "/guilds/{guild_id}/threads/active", guild_id=guild_id)
        return _thread_list.decode(await self.raw(route))


def _thread_member_route(method: str, channel_id: int, user_id: int) -> Route:
    return Route.of(
        method,
        "/channels/{channel_id}/thread-members/{user_id}",
        channel_id=channel_id,
        user_id=user_id,
    )
