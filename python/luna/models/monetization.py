"""SKUs, entitlements and subscriptions."""

from __future__ import annotations

from datetime import datetime

import msgspec

from luna.models.base import Model, Payload

__all__ = ("SKU", "Entitlement", "Subscription", "TestEntitlementPayload")


class SKU(Model, kw_only=True):
    id: int
    type: int
    application_id: int
    name: str
    slug: str
    flags: int = 0


class Entitlement(Model, kw_only=True):
    id: int
    sku_id: int
    application_id: int
    type: int
    user_id: int | None = None
    guild_id: int | None = None
    deleted: bool = False
    consumed: bool = False
    starts_at: datetime | None = None
    ends_at: datetime | None = None
    subscription_id: int | None = None


class TestEntitlementPayload(Payload, kw_only=True):
    """``owner_type`` is 1 for a guild, 2 for a user."""

    sku_id: int
    owner_id: int
    owner_type: int


class Subscription(Model, kw_only=True):
    id: int
    user_id: int
    status: int
    current_period_start: datetime
    current_period_end: datetime
    sku_ids: list[int] = msgspec.field(default_factory=list[int])
    entitlement_ids: list[int] = msgspec.field(default_factory=list[int])
    renewal_sku_ids: list[int] | None = None
    canceled_at: datetime | None = None
    country: str | None = None
