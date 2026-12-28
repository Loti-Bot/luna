from __future__ import annotations

from msgspec import UNSET, UnsetType

from luna.models import CurrentMemberEditPayload, Member, MemberAddPayload, MemberEditPayload
from luna.models.base import Model, Payload
from luna.models.permissions import Permissions
from luna.rest.endpoints._shared import all_in_guild, decode_permissions, in_guild
from luna.rest.route import Route
from luna.rest.transport import Transport, decoder
from luna.rest.transport import query as query_string

__all__ = ("MemberEndpoints", "MemberUserEndpoints")

_CREATED = 201


class _Nick(Payload, kw_only=True):
    nick: str | UnsetType | None = UNSET


class _NickResult(Model, kw_only=True):
    nick: str | None = None


_member = decoder(Member)
_members = decoder(list[Member])
_nick = decoder(_NickResult)


class MemberEndpoints(Transport):
    __slots__: tuple[str, ...] = ()

    async def get_member(self, guild_id: int, user_id: int) -> Member:
        return in_guild(_member.decode(await self.raw(_member_route("GET", guild_id, user_id))), guild_id)

    async def list_members(self, guild_id: int, *, limit: int | None = None, after: int | None = None) -> list[Member]:
        """Needs the ``GUILD_MEMBERS`` intent. Page by passing the highest user id seen as ``after``."""
        route = Route.of("GET", "/guilds/{guild_id}/members", guild_id=guild_id)
        members = _members.decode(await self.raw(route, query=query_string(limit=limit, after=after)))
        return all_in_guild(members, guild_id)

    async def search_members(self, guild_id: int, query: str, *, limit: int | None = None) -> list[Member]:
        """Members whose username or nickname starts with ``query``."""
        route = Route.of("GET", "/guilds/{guild_id}/members/search", guild_id=guild_id)
        members = _members.decode(await self.raw(route, query=query_string(query=query, limit=limit)))
        return all_in_guild(members, guild_id)

    async def add_member(self, guild_id: int, user_id: int, payload: MemberAddPayload) -> Member | None:
        """Joins a user who authorised the app with ``guilds.join``. ``None`` if already a member."""
        response = await self.request(_member_route("PUT", guild_id, user_id), json=payload)
        if response.status != _CREATED:
            return None
        return in_guild(_member.decode(response.body), guild_id)

    async def edit_member(
        self, guild_id: int, user_id: int, payload: MemberEditPayload, *, reason: str | None = None
    ) -> Member:
        route = _member_route("PATCH", guild_id, user_id)
        return in_guild(_member.decode(await self.raw(route, json=payload, reason=reason)), guild_id)

    async def edit_current_member(
        self, guild_id: int, payload: CurrentMemberEditPayload, *, reason: str | None = None
    ) -> Member:
        route = Route.of("PATCH", "/guilds/{guild_id}/members/@me", guild_id=guild_id)
        return in_guild(_member.decode(await self.raw(route, json=payload, reason=reason)), guild_id)

    async def edit_current_nick(self, guild_id: int, nick: str | None, *, reason: str | None = None) -> str | None:
        """Older form of :meth:`edit_current_member` that only sets the nickname."""
        route = Route.of("PATCH", "/guilds/{guild_id}/members/@me/nick", guild_id=guild_id)
        return _nick.decode(await self.raw(route, json=_Nick(nick=nick), reason=reason)).nick

    async def kick_member(self, guild_id: int, user_id: int, *, reason: str | None = None) -> None:
        _ = await self.raw(_member_route("DELETE", guild_id, user_id), reason=reason)

    async def add_member_role(self, guild_id: int, user_id: int, role_id: int, *, reason: str | None = None) -> None:
        _ = await self.raw(_member_role_route("PUT", guild_id, user_id, role_id), reason=reason)

    async def remove_member_role(self, guild_id: int, user_id: int, role_id: int, *, reason: str | None = None) -> None:
        _ = await self.raw(_member_role_route("DELETE", guild_id, user_id, role_id), reason=reason)

    async def get_member_permissions(self, guild_id: int, user_id: int) -> Permissions:
        """The member's guild-level permissions: their roles combined with ``@everyone``."""
        route = Route.of("GET", "/guilds/{guild_id}/permissions/member/{user_id}", guild_id=guild_id, user_id=user_id)
        return decode_permissions(await self.raw(route))


class MemberUserEndpoints(Transport):
    __slots__: tuple[str, ...] = ()

    async def get_current_user_member(self, guild_id: int) -> Member:
        """The user's own membership in a guild. Needs the ``guilds.members.read`` scope."""
        route = Route.of("GET", "/users/@me/guilds/{guild_id}/member", guild_id=guild_id)
        return in_guild(_member.decode(await self.raw(route)), guild_id)


def _member_route(method: str, guild_id: int, user_id: int) -> Route:
    return Route.of(method, "/guilds/{guild_id}/members/{user_id}", guild_id=guild_id, user_id=user_id)


def _member_role_route(method: str, guild_id: int, user_id: int, role_id: int) -> Route:
    return Route.of(
        method,
        "/guilds/{guild_id}/members/{user_id}/roles/{role_id}",
        guild_id=guild_id,
        user_id=user_id,
        role_id=role_id,
    )
