"""Application identities and their game stats profiles.

Every route needs the bot token of ``application_id``, and the user must have granted the
app the ``application_identities.write`` scope.
"""

from __future__ import annotations

import msgspec
from msgspec import UNSET, UnsetType

from luna.models import ApplicationIdentity, IdentityProfile, IdentityProfilePayload
from luna.models.base import Payload
from luna.rest.route import Route
from luna.rest.transport import Transport, decoder, query

__all__ = ("IdentityEndpoints",)


class _Identities(msgspec.Struct, gc=False):
    identities: list[ApplicationIdentity] = msgspec.field(default_factory=list[ApplicationIdentity])


class _DeleteIdentity(Payload, kw_only=True):
    provider_id: str | UnsetType = UNSET


_profile = decoder(IdentityProfile)
_identities = decoder(_Identities)


class IdentityEndpoints(Transport):
    __slots__: tuple[str, ...] = ()

    async def get_identity_profile(
        self, application_id: int, user_id: int, provider_issued_user_id: str
    ) -> IdentityProfile:
        return _profile.decode(await self.raw(_profile_route("GET", application_id, user_id, provider_issued_user_id)))

    async def update_identity_profile(
        self, application_id: int, user_id: int, provider_issued_user_id: str, payload: IdentityProfilePayload
    ) -> IdentityProfile | None:
        """Creates the identity on first write. Returns the profile when Discord sends one back."""
        route = _profile_route("PATCH", application_id, user_id, provider_issued_user_id)
        body = await self.raw(route, json=payload)
        return _profile.decode(body) if body else None

    async def get_user_identities(self, user_id: int, application_id: int) -> list[ApplicationIdentity]:
        route = Route.of(
            "GET",
            "/users/{user_id}/application-identities/{application_id}",
            user_id=user_id,
            application_id=application_id,
        )
        return _identities.decode(await self.raw(route)).identities

    async def get_identities_by_external_id(
        self,
        application_id: int,
        provider_type: str,
        provider_issued_user_id: str,
        *,
        provider_id: str | None = None,
    ) -> list[ApplicationIdentity]:
        route = Route.of(
            "GET",
            "/applications/{application_id}/application-identities/{provider_type}/{provider_issued_user_id}",
            application_id=application_id,
            provider_type=provider_type,
            provider_issued_user_id=provider_issued_user_id,
        )
        return _identities.decode(await self.raw(route, query=query(provider_id=provider_id))).identities

    async def delete_identity(
        self,
        user_id: int,
        application_id: int,
        provider_type: str,
        provider_issued_user_id: str,
        *,
        provider_id: str | None = None,
    ) -> None:
        """Also deletes the profile stored on it. Discord refuses to delete the last linked identity."""
        route = Route.of(
            "POST",
            "/users/{user_id}/application-identities/{application_id}/{provider_type}/{provider_issued_user_id}/delete",
            user_id=user_id,
            application_id=application_id,
            provider_type=provider_type,
            provider_issued_user_id=provider_issued_user_id,
        )
        body = _DeleteIdentity(provider_id=provider_id if provider_id is not None else UNSET)
        _ = await self.raw(route, json=body)


def _profile_route(method: str, application_id: int, user_id: int, provider_issued_user_id: str) -> Route:
    return Route.of(
        method,
        "/applications/{application_id}/users/{user_id}/identities/{provider_issued_user_id}/profile",
        application_id=application_id,
        user_id=user_id,
        provider_issued_user_id=provider_issued_user_id,
    )
