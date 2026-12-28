"""SKUs, entitlements and subscriptions."""

from __future__ import annotations

from collections.abc import Sequence

from luna.models import SKU, Entitlement, Subscription, TestEntitlementPayload
from luna.rest.route import Route
from luna.rest.transport import Transport, decoder, query

__all__ = ("MonetizationEndpoints",)

_skus = decoder(list[SKU])
_entitlement = decoder(Entitlement)
_entitlements = decoder(list[Entitlement])
_subscription = decoder(Subscription)
_subscriptions = decoder(list[Subscription])


class MonetizationEndpoints(Transport):
    __slots__: tuple[str, ...] = ()

    async def get_skus(self, application_id: int) -> list[SKU]:
        route = Route.of("GET", "/applications/{application_id}/skus", application_id=application_id)
        return _skus.decode(await self.raw(route))

    async def get_entitlements(
        self,
        application_id: int,
        *,
        user_id: int | None = None,
        guild_id: int | None = None,
        sku_ids: Sequence[int] = (),
        before: int | None = None,
        after: int | None = None,
        limit: int | None = None,
        exclude_ended: bool | None = None,
        exclude_deleted: bool | None = None,
    ) -> list[Entitlement]:
        route = Route.of("GET", "/applications/{application_id}/entitlements", application_id=application_id)
        params = query(
            user_id=user_id,
            guild_id=guild_id,
            sku_ids=",".join(str(sku_id) for sku_id in sku_ids) or None,
            before=before,
            after=after,
            limit=limit,
            exclude_ended=exclude_ended,
            exclude_deleted=exclude_deleted,
        )
        return _entitlements.decode(await self.raw(route, query=params))

    async def get_entitlement(self, application_id: int, entitlement_id: int) -> Entitlement:
        return _entitlement.decode(await self.raw(_entitlement_route("GET", application_id, entitlement_id)))

    async def consume_entitlement(self, application_id: int, entitlement_id: int) -> None:
        """Marks a one-time purchase as used."""
        route = Route.of(
            "POST",
            "/applications/{application_id}/entitlements/{entitlement_id}/consume",
            application_id=application_id,
            entitlement_id=entitlement_id,
        )
        _ = await self.raw(route)

    async def create_test_entitlement(self, application_id: int, payload: TestEntitlementPayload) -> Entitlement:
        """Grants a free entitlement for testing. It never expires and has no subscription."""
        route = Route.of("POST", "/applications/{application_id}/entitlements", application_id=application_id)
        return _entitlement.decode(await self.raw(route, json=payload))

    async def delete_test_entitlement(self, application_id: int, entitlement_id: int) -> None:
        _ = await self.raw(_entitlement_route("DELETE", application_id, entitlement_id))

    async def get_sku_subscriptions(
        self,
        sku_id: int,
        *,
        user_id: int | None = None,
        before: int | None = None,
        after: int | None = None,
        limit: int | None = None,
    ) -> list[Subscription]:
        route = Route.of("GET", "/skus/{sku_id}/subscriptions", sku_id=sku_id)
        params = query(user_id=user_id, before=before, after=after, limit=limit)
        return _subscriptions.decode(await self.raw(route, query=params))

    async def get_sku_subscription(self, sku_id: int, subscription_id: int) -> Subscription:
        route = Route.of(
            "GET",
            "/skus/{sku_id}/subscriptions/{subscription_id}",
            sku_id=sku_id,
            subscription_id=subscription_id,
        )
        return _subscription.decode(await self.raw(route))


def _entitlement_route(method: str, application_id: int, entitlement_id: int) -> Route:
    return Route.of(
        method,
        "/applications/{application_id}/entitlements/{entitlement_id}",
        application_id=application_id,
        entitlement_id=entitlement_id,
    )
