from __future__ import annotations

import msgspec

from luna.models.base import Model
from luna.models.channel import Channel
from luna.models.command import ApplicationCommand
from luna.models.guild import Integration
from luna.models.moderation import AutoModRule
from luna.models.scheduled_event import ScheduledEvent
from luna.models.user import User
from luna.models.webhook import Webhook

__all__ = ("AuditLog", "AuditLogChange", "AuditLogEntry", "AuditLogEntryInfo")


class AuditLogChange(Model, kw_only=True):
    """Values are decoded JSON (dict, list, str, int, ...): their type depends on ``key``."""

    key: str
    new_value: object = None
    old_value: object = None


class AuditLogEntryInfo(Model, kw_only=True):
    """Extra context for some action types. Discord sends counts as strings."""

    application_id: int | None = None
    auto_moderation_rule_name: str | None = None
    auto_moderation_rule_trigger_type: str | None = None
    channel_id: int | None = None
    count: str | None = None
    delete_member_days: str | None = None
    id: int | None = None
    members_removed: str | None = None
    message_id: int | None = None
    role_name: str | None = None
    status: str | None = None
    type: str | None = None
    integration_type: str | None = None


class AuditLogEntry(Model, kw_only=True):
    id: int
    action_type: int
    target_id: str | None = None
    """Usually a snowflake, but not for every action type, so it stays a string."""
    user_id: int | None = None
    changes: list[AuditLogChange] = msgspec.field(default_factory=list[AuditLogChange])
    options: AuditLogEntryInfo | None = None
    reason: str | None = None


class AuditLog(Model, kw_only=True):
    audit_log_entries: list[AuditLogEntry] = msgspec.field(default_factory=list[AuditLogEntry])
    application_commands: list[ApplicationCommand] = msgspec.field(default_factory=list[ApplicationCommand])
    auto_moderation_rules: list[AutoModRule] = msgspec.field(default_factory=list[AutoModRule])
    guild_scheduled_events: list[ScheduledEvent] = msgspec.field(default_factory=list[ScheduledEvent])
    integrations: list[Integration] = msgspec.field(default_factory=list[Integration])
    threads: list[Channel] = msgspec.field(default_factory=list[Channel])
    users: list[User] = msgspec.field(default_factory=list[User])
    webhooks: list[Webhook] = msgspec.field(default_factory=list[Webhook])
