from __future__ import annotations

from collections.abc import Sequence

from luna.models import (
    ActivityInstance,
    Application,
    ApplicationEditPayload,
    AuthorizationInfo,
    RoleConnection,
    RoleConnectionMetadata,
    RoleConnectionPayload,
)
from luna.rest.route import Route
from luna.rest.transport import Transport, decoder

__all__ = ("ApplicationEndpoints", "ApplicationUserEndpoints")

_application = decoder(Application)
_activity_instance = decoder(ActivityInstance)
_metadata = decoder(list[RoleConnectionMetadata])
_authorization = decoder(AuthorizationInfo)
_role_connection = decoder(RoleConnection)


class ApplicationEndpoints(Transport):
    __slots__: tuple[str, ...] = ()

    async def get_current_application(self) -> Application:
        return _application.decode(await self.raw(Route.of("GET", "/applications/@me")))

    async def edit_current_application(self, payload: ApplicationEditPayload) -> Application:
        return _application.decode(await self.raw(Route.of("PATCH", "/applications/@me"), json=payload))

    async def get_bot_application_info(self) -> Application:
        """The bot's application through the OAuth2 route; same data as :meth:`get_current_application`."""
        return _application.decode(await self.raw(Route.of("GET", "/oauth2/applications/@me")))

    async def get_activity_instance(self, application_id: int, instance_id: str) -> ActivityInstance:
        route = Route.of(
            "GET",
            "/applications/{application_id}/activity-instances/{instance_id}",
            application_id=application_id,
            instance_id=instance_id,
        )
        return _activity_instance.decode(await self.raw(route))

    async def get_role_connection_metadata(self, application_id: int) -> list[RoleConnectionMetadata]:
        route = Route.of(
            "GET", "/applications/{application_id}/role-connections/metadata", application_id=application_id
        )
        return _metadata.decode(await self.raw(route))

    async def update_role_connection_metadata(
        self, application_id: int, records: Sequence[RoleConnectionMetadata]
    ) -> list[RoleConnectionMetadata]:
        """Replaces every record. An application can have at most 5."""
        route = Route.of(
            "PUT", "/applications/{application_id}/role-connections/metadata", application_id=application_id
        )
        return _metadata.decode(await self.raw(route, json=list(records)))


class ApplicationUserEndpoints(Transport):
    __slots__: tuple[str, ...] = ()

    async def get_authorization_info(self) -> AuthorizationInfo:
        return _authorization.decode(await self.raw(Route.of("GET", "/oauth2/@me")))

    async def get_role_connection(self, application_id: int) -> RoleConnection:
        """Requires the ``role_connections.write`` scope for ``application_id``."""
        route = Route.of(
            "GET", "/users/@me/applications/{application_id}/role-connection", application_id=application_id
        )
        return _role_connection.decode(await self.raw(route))

    async def update_role_connection(self, application_id: int, payload: RoleConnectionPayload) -> RoleConnection:
        route = Route.of(
            "PUT", "/users/@me/applications/{application_id}/role-connection", application_id=application_id
        )
        return _role_connection.decode(await self.raw(route, json=payload))

    async def delete_role_connection(self, application_id: int) -> None:
        route = Route.of(
            "DELETE", "/users/@me/applications/{application_id}/role-connection", application_id=application_id
        )
        _ = await self.raw(route)
