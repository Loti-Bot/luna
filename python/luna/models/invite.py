from __future__ import annotations

from datetime import datetime
from typing import ClassVar

import msgspec
from msgspec import UNSET, UnsetType

from luna.models._state import client
from luna.models.base import Model, Payload
from luna.models.channel import PartialChannel
from luna.models.guild import PartialGuild
from luna.models.scheduled_event import ScheduledEvent
from luna.models.user import User

__all__ = ("Invite", "InviteCreatePayload", "TargetUsersJob", "VanityInvite")


class Invite(Model, kw_only=True):
    """The metadata fields (``uses`` to ``created_at``) are only sent to members who can manage it."""

    code: str
    type: int = 0
    guild: PartialGuild | None = None
    channel: PartialChannel | None = None
    inviter: User | None = None
    target_type: int | None = None
    target_user: User | None = None
    target_application: msgspec.Raw | None = None
    approximate_presence_count: int | None = None
    approximate_member_count: int | None = None
    expires_at: datetime | None = None
    guild_scheduled_event: ScheduledEvent | None = None
    flags: int = 0
    uses: int | None = None
    max_uses: int | None = None
    max_age: int | None = None
    temporary: bool = False
    created_at: datetime | None = None

    @property
    def url(self) -> str:
        return f"https://discord.gg/{self.code}"

    async def delete(self, *, reason: str | None = None) -> Invite:
        return await client().delete_invite(self.code, reason=reason)


class VanityInvite(Model, kw_only=True):
    code: str | None = None
    uses: int = 0


class InviteCreatePayload(Payload, kw_only=True):
    """Body of Create Channel Invite. To restrict the invite to many users, pass a CSV file to
    :meth:`~luna.rest.HTTPClient.create_channel_invite` instead of ``target_user_ids``."""

    max_age: int | UnsetType = UNSET
    """Seconds until expiry, 0 for never; at most 604800 (7 days). Discord defaults to 86400."""
    max_uses: int | UnsetType = UNSET
    temporary: bool | UnsetType = UNSET
    unique: bool | UnsetType = UNSET
    target_type: int | UnsetType = UNSET
    target_user_id: int | UnsetType = UNSET
    target_application_id: int | UnsetType = UNSET
    target_user_ids: list[int] | UnsetType = UNSET
    role_ids: list[int] | UnsetType = UNSET


class TargetUsersJob(Model, kw_only=True):
    """Progress of the asynchronous CSV import behind an invite's target users."""

    PROCESSING: ClassVar[int] = 1
    COMPLETED: ClassVar[int] = 2
    FAILED: ClassVar[int] = 3

    status: int
    total_users: int = 0
    processed_users: int = 0
    created_at: datetime | None = None
    completed_at: datetime | None = None
    error_message: str | None = None
