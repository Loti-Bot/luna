from __future__ import annotations

from collections.abc import Mapping, Sequence

from luna.models import Channel, Connection, PartialGuild, User, UserEditPayload
from luna.models.base import Payload
from luna.rest.route import Route
from luna.rest.transport import Transport, decoder, query

__all__ = ("ConnectionUserEndpoints", "CurrentUserEndpoints", "UserEndpoints")


class _DM(Payload, kw_only=True):
    recipient_id: int


class _GroupDM(Payload, kw_only=True):
    access_tokens: list[str]
    nicks: dict[int, str]


_user = decoder(User)
_guilds = decoder(list[PartialGuild])
_channel = decoder(Channel)
_connections = decoder(list[Connection])


class CurrentUserEndpoints(Transport):
    """Routes about "the current user", valid for the bot token and for OAuth2 tokens alike."""

    __slots__: tuple[str, ...] = ()

    async def get_current_user(self) -> User:
        return _user.decode(await self.raw(Route.of("GET", "/users/@me")))

    async def get_current_user_guilds(
        self,
        *,
        before: int | None = None,
        after: int | None = None,
        limit: int | None = None,
        with_counts: bool | None = None,
        shard: int | None = None,
    ) -> list[PartialGuild]:
        """At most 200 per call. Bots using large bot sharding must pass ``shard``."""
        route = Route.of("GET", "/users/@me/guilds")
        params = query(before=before, after=after, limit=limit, with_counts=with_counts, shard=shard)
        return _guilds.decode(await self.raw(route, query=params))


class UserEndpoints(Transport):
    __slots__: tuple[str, ...] = ()

    async def get_user(self, user_id: int) -> User:
        return _user.decode(await self.raw(Route.of("GET", "/users/{user_id}", user_id=user_id)))

    async def edit_current_user(self, payload: UserEditPayload) -> User:
        return _user.decode(await self.raw(Route.of("PATCH", "/users/@me"), json=payload))

    async def leave_guild(self, guild_id: int) -> None:
        _ = await self.raw(Route.of("DELETE", "/users/@me/guilds/{guild_id}", guild_id=guild_id))

    async def create_dm(self, user_id: int) -> Channel:
        """Opens (or returns the existing) DM channel with a user."""
        route = Route.of("POST", "/users/@me/channels")
        return _channel.decode(await self.raw(route, json=_DM(recipient_id=user_id)))

    async def create_group_dm(self, access_tokens: Sequence[str], nicks: Mapping[int, str] | None = None) -> Channel:
        """Creates a group DM with users who granted ``gdm.join``. Limited to 10 active group DMs."""
        payload = _GroupDM(access_tokens=list(access_tokens), nicks=dict(nicks or {}))
        return _channel.decode(await self.raw(Route.of("POST", "/users/@me/channels"), json=payload))


class ConnectionUserEndpoints(Transport):
    __slots__: tuple[str, ...] = ()

    async def get_connections(self) -> list[Connection]:
        """Needs the ``connections`` scope."""
        return _connections.decode(await self.raw(Route.of("GET", "/users/@me/connections")))
