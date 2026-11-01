from __future__ import annotations

from collections.abc import Sequence

import msgspec

from luna.models import ApplicationCommand, CommandPermission, CommandPermissionsPayload, GuildCommandPermissions
from luna.rest.route import Route
from luna.rest.transport import Transport, decoder, query

__all__ = ("CommandEndpoints", "CommandUserEndpoints")

_command = decoder(ApplicationCommand)
_commands = decoder(list[ApplicationCommand])
_permissions = decoder(GuildCommandPermissions)
_permission_list = decoder(list[GuildCommandPermissions])


class CommandEndpoints(Transport):
    """Global commands when ``guild_id`` is ``None``, otherwise that guild's commands.

    Command payloads are the structs :mod:`luna.commands` builds, or any struct with the same
    fields. Creating a command with an existing name overwrites it.
    """

    __slots__: tuple[str, ...] = ()

    async def get_commands(
        self, application_id: int, guild_id: int | None = None, *, with_localizations: bool | None = None
    ) -> list[ApplicationCommand]:
        route = _commands_route("GET", application_id, guild_id)
        return _commands.decode(await self.raw(route, query=query(with_localizations=with_localizations)))

    async def bulk_overwrite_commands(
        self, application_id: int, commands: Sequence[msgspec.Struct], guild_id: int | None = None
    ) -> list[ApplicationCommand]:
        route = _commands_route("PUT", application_id, guild_id)
        return _commands.decode(await self.raw(route, json=list(commands)))

    async def create_command(
        self, application_id: int, command: msgspec.Struct, guild_id: int | None = None
    ) -> ApplicationCommand:
        route = _commands_route("POST", application_id, guild_id)
        return _command.decode(await self.raw(route, json=command))

    async def get_command(
        self, application_id: int, command_id: int, guild_id: int | None = None
    ) -> ApplicationCommand:
        return _command.decode(await self.raw(_command_route("GET", application_id, command_id, guild_id)))

    async def edit_command(
        self, application_id: int, command_id: int, command: msgspec.Struct, guild_id: int | None = None
    ) -> ApplicationCommand:
        """Fields present in ``command`` replace the stored values entirely."""
        route = _command_route("PATCH", application_id, command_id, guild_id)
        return _command.decode(await self.raw(route, json=command))

    async def delete_command(self, application_id: int, command_id: int, guild_id: int | None = None) -> None:
        _ = await self.raw(_command_route("DELETE", application_id, command_id, guild_id))

    async def get_guild_command_permissions(self, application_id: int, guild_id: int) -> list[GuildCommandPermissions]:
        route = Route.of(
            "GET",
            "/applications/{application_id}/guilds/{guild_id}/commands/permissions",
            application_id=application_id,
            guild_id=guild_id,
        )
        return _permission_list.decode(await self.raw(route))

    async def get_command_permissions(
        self, application_id: int, guild_id: int, command_id: int
    ) -> GuildCommandPermissions:
        return _permissions.decode(await self.raw(_permissions_route("GET", application_id, guild_id, command_id)))


class CommandUserEndpoints(Transport):
    __slots__: tuple[str, ...] = ()

    async def edit_command_permissions(
        self, application_id: int, guild_id: int, command_id: int, permissions: Sequence[CommandPermission]
    ) -> GuildCommandPermissions:
        """Needs a token with ``applications.commands.permissions.update`` from a user who can
        manage the guild and its roles; a bot token is rejected."""
        route = _permissions_route("PUT", application_id, guild_id, command_id)
        payload = CommandPermissionsPayload(permissions=list(permissions))
        return _permissions.decode(await self.raw(route, json=payload))


def _commands_route(method: str, application_id: int, guild_id: int | None) -> Route:
    if guild_id is None:
        return Route.of(method, "/applications/{application_id}/commands", application_id=application_id)
    return Route.of(
        method,
        "/applications/{application_id}/guilds/{guild_id}/commands",
        application_id=application_id,
        guild_id=guild_id,
    )


def _command_route(method: str, application_id: int, command_id: int, guild_id: int | None) -> Route:
    if guild_id is None:
        return Route.of(
            method,
            "/applications/{application_id}/commands/{command_id}",
            application_id=application_id,
            command_id=command_id,
        )
    return Route.of(
        method,
        "/applications/{application_id}/guilds/{guild_id}/commands/{command_id}",
        application_id=application_id,
        guild_id=guild_id,
        command_id=command_id,
    )


def _permissions_route(method: str, application_id: int, guild_id: int, command_id: int) -> Route:
    return Route.of(
        method,
        "/applications/{application_id}/guilds/{guild_id}/commands/{command_id}/permissions",
        application_id=application_id,
        guild_id=guild_id,
        command_id=command_id,
    )
