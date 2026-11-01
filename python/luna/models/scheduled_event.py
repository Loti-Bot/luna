from __future__ import annotations

from datetime import datetime

from msgspec import UNSET, UnsetType

from luna.models._state import client
from luna.models.base import Model, Payload
from luna.models.member import Member
from luna.models.user import User

__all__ = (
    "EntityMetadata",
    "RecurrenceRule",
    "RecurrenceWeekday",
    "ScheduledEvent",
    "ScheduledEventCreatePayload",
    "ScheduledEventEditPayload",
    "ScheduledEventUser",
)


class EntityMetadata(Model, kw_only=True):
    location: str | UnsetType = UNSET
    """Required for ``EXTERNAL`` events, 1-100 characters."""


class RecurrenceWeekday(Model, kw_only=True):
    n: int
    """Which week of the month, 1-5."""
    day: int


class RecurrenceRule(Model, kw_only=True):
    """Discord accepts a subset of iCalendar recurrence; see the scheduled event docs for limits."""

    start: datetime
    frequency: int
    interval: int
    end: datetime | None = None
    by_weekday: list[int] | None = None
    by_n_weekday: list[RecurrenceWeekday] | None = None
    by_month: list[int] | None = None
    by_month_day: list[int] | None = None
    by_year_day: list[int] | None = None
    count: int | None = None


class ScheduledEvent(Model, kw_only=True):
    id: int
    guild_id: int
    name: str
    scheduled_start_time: datetime
    privacy_level: int
    status: int
    entity_type: int
    channel_id: int | None = None
    creator_id: int | None = None
    description: str | None = None
    scheduled_end_time: datetime | None = None
    entity_id: int | None = None
    entity_metadata: EntityMetadata | None = None
    creator: User | None = None
    user_count: int | None = None
    image: str | None = None
    recurrence_rule: RecurrenceRule | None = None

    async def edit(self, payload: ScheduledEventEditPayload, *, reason: str | None = None) -> ScheduledEvent:
        return await client().edit_scheduled_event(self.guild_id, self.id, payload, reason=reason)

    async def delete(self, *, reason: str | None = None) -> None:
        await client().delete_scheduled_event(self.guild_id, self.id, reason=reason)

    async def fetch_users(
        self,
        *,
        limit: int | None = None,
        with_member: bool | None = None,
        before: int | None = None,
        after: int | None = None,
    ) -> list[ScheduledEventUser]:
        return await client().get_scheduled_event_users(
            self.guild_id, self.id, limit=limit, with_member=with_member, before=before, after=after
        )


class ScheduledEventUser(Model, kw_only=True):
    guild_scheduled_event_id: int
    user: User
    member: Member | None = None


class ScheduledEventCreatePayload(Payload, kw_only=True):
    """``channel_id`` is required for stage and voice events; ``entity_metadata`` and
    ``scheduled_end_time`` for external ones. ``image`` is a data URI."""

    name: str
    privacy_level: int
    scheduled_start_time: datetime
    entity_type: int
    channel_id: int | UnsetType = UNSET
    entity_metadata: EntityMetadata | UnsetType = UNSET
    scheduled_end_time: datetime | UnsetType = UNSET
    description: str | UnsetType = UNSET
    image: str | UnsetType = UNSET
    recurrence_rule: RecurrenceRule | UnsetType = UNSET


class ScheduledEventEditPayload(Payload, kw_only=True):
    """Set ``channel_id=None`` when switching an event to ``EXTERNAL``."""

    name: str | UnsetType = UNSET
    privacy_level: int | UnsetType = UNSET
    scheduled_start_time: datetime | UnsetType = UNSET
    scheduled_end_time: datetime | UnsetType = UNSET
    entity_type: int | UnsetType = UNSET
    status: int | UnsetType = UNSET
    channel_id: int | UnsetType | None = UNSET
    entity_metadata: EntityMetadata | UnsetType | None = UNSET
    description: str | UnsetType | None = UNSET
    image: str | UnsetType = UNSET
    recurrence_rule: RecurrenceRule | UnsetType | None = UNSET
