"""Voice regions, voice states and stage instances."""

from __future__ import annotations

from datetime import datetime

from msgspec import UNSET, UnsetType

from luna.models._state import client
from luna.models.base import Model, Payload
from luna.models.member import Member

__all__ = (
    "CurrentVoiceStateEditPayload",
    "StageInstance",
    "StageInstanceCreatePayload",
    "StageInstanceEditPayload",
    "VoiceRegion",
    "VoiceState",
    "VoiceStateEditPayload",
)


class VoiceRegion(Model, kw_only=True):
    id: str
    name: str
    optimal: bool = False
    deprecated: bool = False
    custom: bool = False


class VoiceState(Model, kw_only=True):
    user_id: int
    channel_id: int | None = None
    guild_id: int | None = None
    member: Member | None = None
    session_id: str = ""
    deaf: bool = False
    mute: bool = False
    self_deaf: bool = False
    self_mute: bool = False
    self_stream: bool = False
    self_video: bool = False
    suppress: bool = False
    request_to_speak_timestamp: datetime | None = None


class CurrentVoiceStateEditPayload(Payload, kw_only=True):
    """Stage channels only. ``channel_id`` must be the stage the user is already in."""

    channel_id: int | UnsetType = UNSET
    suppress: bool | UnsetType = UNSET
    request_to_speak_timestamp: datetime | UnsetType | None = UNSET


class VoiceStateEditPayload(Payload, kw_only=True):
    channel_id: int | UnsetType = UNSET
    suppress: bool | UnsetType = UNSET


class StageInstance(Model, kw_only=True):
    id: int
    guild_id: int
    channel_id: int
    topic: str
    privacy_level: int = 2
    discoverable_disabled: bool = False
    guild_scheduled_event_id: int | None = None

    async def edit(self, payload: StageInstanceEditPayload, *, reason: str | None = None) -> StageInstance:
        return await client().edit_stage_instance(self.channel_id, payload, reason=reason)

    async def delete(self, *, reason: str | None = None) -> None:
        """Ends the stage."""
        await client().delete_stage_instance(self.channel_id, reason=reason)


class StageInstanceCreatePayload(Payload, kw_only=True):
    channel_id: int
    topic: str
    privacy_level: int | UnsetType = UNSET
    send_start_notification: bool | UnsetType = UNSET
    guild_scheduled_event_id: int | UnsetType = UNSET


class StageInstanceEditPayload(Payload, kw_only=True):
    topic: str | UnsetType = UNSET
    privacy_level: int | UnsetType = UNSET
