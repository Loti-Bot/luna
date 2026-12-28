from __future__ import annotations

from collections.abc import Sequence

from luna.models import Role, RolePayload, RolePositionPayload
from luna.models.permissions import Permissions
from luna.rest.endpoints._shared import all_in_guild, decode_permissions, in_guild
from luna.rest.route import Route
from luna.rest.transport import Transport, decoder

__all__ = ("RoleEndpoints",)

_role = decoder(Role)
_roles = decoder(list[Role])
_member_counts = decoder(dict[int, int])


class RoleEndpoints(Transport):
    __slots__: tuple[str, ...] = ()

    async def get_roles(self, guild_id: int) -> list[Role]:
        route = Route.of("GET", "/guilds/{guild_id}/roles", guild_id=guild_id)
        return all_in_guild(_roles.decode(await self.raw(route)), guild_id)

    async def get_role(self, guild_id: int, role_id: int) -> Role:
        return in_guild(_role.decode(await self.raw(_role_route("GET", guild_id, role_id))), guild_id)

    async def create_role(self, guild_id: int, payload: RolePayload, *, reason: str | None = None) -> Role:
        route = Route.of("POST", "/guilds/{guild_id}/roles", guild_id=guild_id)
        return in_guild(_role.decode(await self.raw(route, json=payload, reason=reason)), guild_id)

    async def edit_role(self, guild_id: int, role_id: int, payload: RolePayload, *, reason: str | None = None) -> Role:
        route = _role_route("PATCH", guild_id, role_id)
        return in_guild(_role.decode(await self.raw(route, json=payload, reason=reason)), guild_id)

    async def edit_role_positions(
        self, guild_id: int, positions: Sequence[RolePositionPayload], *, reason: str | None = None
    ) -> list[Role]:
        """Returns every role of the guild after the move."""
        route = Route.of("PATCH", "/guilds/{guild_id}/roles", guild_id=guild_id)
        return all_in_guild(_roles.decode(await self.raw(route, json=list(positions), reason=reason)), guild_id)

    async def delete_role(self, guild_id: int, role_id: int, *, reason: str | None = None) -> None:
        _ = await self.raw(_role_route("DELETE", guild_id, role_id), reason=reason)

    async def get_role_member_counts(self, guild_id: int) -> dict[int, int]:
        """Members per role id, without ``@everyone``."""
        route = Route.of("GET", "/guilds/{guild_id}/roles/member-counts", guild_id=guild_id)
        return _member_counts.decode(await self.raw(route))

    async def get_role_permissions(self, guild_id: int, role_id: int) -> Permissions:
        """What the role and ``@everyone`` grant together at guild level."""
        route = Route.of("GET", "/guilds/{guild_id}/permissions/role/{role_id}", guild_id=guild_id, role_id=role_id)
        return decode_permissions(await self.raw(route))


def _role_route(method: str, guild_id: int, role_id: int) -> Route:
    return Route.of(method, "/guilds/{guild_id}/roles/{role_id}", guild_id=guild_id, role_id=role_id)
