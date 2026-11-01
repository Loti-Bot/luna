"""Bans, pruning, incident actions and auto moderation rules."""

from __future__ import annotations

from datetime import datetime

import msgspec
from msgspec import UNSET, UnsetType

from luna.models._state import client
from luna.models.base import Model, Payload
from luna.models.user import User

__all__ = (
    "AutoModAction",
    "AutoModActionMetadata",
    "AutoModRule",
    "AutoModRuleCreatePayload",
    "AutoModRuleEditPayload",
    "AutoModTriggerMetadata",
    "Ban",
    "BanPayload",
    "BulkBanPayload",
    "BulkBanResult",
    "IncidentActionsPayload",
    "PrunePayload",
)


class Ban(Model, kw_only=True):
    user: User
    reason: str | None = None


class BanPayload(Payload, kw_only=True):
    """``delete_message_seconds`` removes the user's messages from that window, up to 7 days."""

    delete_message_seconds: int | UnsetType = UNSET


class BulkBanPayload(Payload, kw_only=True):
    user_ids: list[int]
    """At most 200 users."""
    delete_message_seconds: int | UnsetType = UNSET


class BulkBanResult(Model, kw_only=True):
    banned_users: list[int] = msgspec.field(default_factory=list[int])
    failed_users: list[int] = msgspec.field(default_factory=list[int])


class PrunePayload(Payload, kw_only=True):
    """``compute_prune_count=False`` is recommended for large guilds; the result is then ``None``."""

    days: int | UnsetType = UNSET
    compute_prune_count: bool | UnsetType = UNSET
    include_roles: list[int] | UnsetType = UNSET


class IncidentActionsPayload(Payload, kw_only=True):
    """Each timestamp may be at most 24 hours ahead. ``None`` lifts the restriction."""

    invites_disabled_until: datetime | UnsetType | None = UNSET
    dms_disabled_until: datetime | UnsetType | None = UNSET


class AutoModTriggerMetadata(Model, kw_only=True):
    keyword_filter: list[str] | UnsetType = UNSET
    regex_patterns: list[str] | UnsetType = UNSET
    presets: list[int] | UnsetType = UNSET
    allow_list: list[str] | UnsetType = UNSET
    mention_total_limit: int | UnsetType = UNSET
    mention_raid_protection_enabled: bool | UnsetType = UNSET


class AutoModActionMetadata(Model, kw_only=True):
    channel_id: int | UnsetType = UNSET
    duration_seconds: int | UnsetType = UNSET
    custom_message: str | UnsetType = UNSET


class AutoModAction(Model, kw_only=True):
    type: int
    metadata: AutoModActionMetadata | UnsetType = UNSET


class AutoModRule(Model, kw_only=True):
    id: int
    guild_id: int
    name: str
    creator_id: int
    event_type: int
    trigger_type: int
    trigger_metadata: AutoModTriggerMetadata = msgspec.field(default_factory=AutoModTriggerMetadata)
    actions: list[AutoModAction] = msgspec.field(default_factory=list[AutoModAction])
    enabled: bool = False
    exempt_roles: list[int] = msgspec.field(default_factory=list[int])
    exempt_channels: list[int] = msgspec.field(default_factory=list[int])

    async def edit(self, payload: AutoModRuleEditPayload, *, reason: str | None = None) -> AutoModRule:
        return await client().edit_automod_rule(self.guild_id, self.id, payload, reason=reason)

    async def delete(self, *, reason: str | None = None) -> None:
        await client().delete_automod_rule(self.guild_id, self.id, reason=reason)


class AutoModRuleCreatePayload(Payload, kw_only=True):
    name: str
    event_type: int
    trigger_type: int
    actions: list[AutoModAction]
    trigger_metadata: AutoModTriggerMetadata | UnsetType = UNSET
    enabled: bool | UnsetType = UNSET
    exempt_roles: list[int] | UnsetType = UNSET
    exempt_channels: list[int] | UnsetType = UNSET


class AutoModRuleEditPayload(Payload, kw_only=True):
    """The trigger type of a rule cannot change."""

    name: str | UnsetType = UNSET
    event_type: int | UnsetType = UNSET
    trigger_metadata: AutoModTriggerMetadata | UnsetType = UNSET
    actions: list[AutoModAction] | UnsetType = UNSET
    enabled: bool | UnsetType = UNSET
    exempt_roles: list[int] | UnsetType = UNSET
    exempt_channels: list[int] | UnsetType = UNSET
