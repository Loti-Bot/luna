"""Voice regions, voice states, stage instances and playing soundboard sounds."""

from __future__ import annotations

from msgspec import UNSET, UnsetType

from luna.models import (
    CurrentVoiceStateEditPayload,
    StageInstance,
    StageInstanceCreatePayload,
    StageInstanceEditPayload,
    VoiceRegion,
    VoiceState,
    VoiceStateEditPayload,
)
from luna.models.base import Payload
from luna.rest.route import Route
from luna.rest.transport import Transport, decoder

__all__ = ("VoiceEndpoints",)


class _SoundboardPlay(Payload, kw_only=True):
    sound_id: int
    source_guild_id: int | UnsetType = UNSET


_regions = decoder(list[VoiceRegion])
_voice_state = decoder(VoiceState)
_stage = decoder(StageInstance)


class VoiceEndpoints(Transport):
    __slots__: tuple[str, ...] = ()

    async def get_voice_regions(self) -> list[VoiceRegion]:
        return _regions.decode(await self.raw(Route.of("GET", "/voice/regions")))

    async def get_guild_voice_regions(self, guild_id: int) -> list[VoiceRegion]:
        """Like :meth:`get_voice_regions`, plus VIP servers for VIP guilds."""
        route = Route.of("GET", "/guilds/{guild_id}/regions", guild_id=guild_id)
        return _regions.decode(await self.raw(route))

    async def get_current_voice_state(self, guild_id: int) -> VoiceState:
        route = Route.of("GET", "/guilds/{guild_id}/voice-states/@me", guild_id=guild_id)
        return _voice_state.decode(await self.raw(route))

    async def get_voice_state(self, guild_id: int, user_id: int) -> VoiceState:
        route = Route.of("GET", "/guilds/{guild_id}/voice-states/{user_id}", guild_id=guild_id, user_id=user_id)
        return _voice_state.decode(await self.raw(route))

    async def edit_current_voice_state(self, guild_id: int, payload: CurrentVoiceStateEditPayload) -> None:
        route = Route.of("PATCH", "/guilds/{guild_id}/voice-states/@me", guild_id=guild_id)
        _ = await self.raw(route, json=payload)

    async def edit_voice_state(self, guild_id: int, user_id: int, payload: VoiceStateEditPayload) -> None:
        """Invites a user to speak on stage (``suppress=False``) or moves them to the audience."""
        route = Route.of("PATCH", "/guilds/{guild_id}/voice-states/{user_id}", guild_id=guild_id, user_id=user_id)
        _ = await self.raw(route, json=payload)

    async def create_stage_instance(
        self, payload: StageInstanceCreatePayload, *, reason: str | None = None
    ) -> StageInstance:
        return _stage.decode(await self.raw(Route.of("POST", "/stage-instances"), json=payload, reason=reason))

    async def get_stage_instance(self, channel_id: int) -> StageInstance:
        return _stage.decode(await self.raw(_stage_route("GET", channel_id)))

    async def edit_stage_instance(
        self, channel_id: int, payload: StageInstanceEditPayload, *, reason: str | None = None
    ) -> StageInstance:
        return _stage.decode(await self.raw(_stage_route("PATCH", channel_id), json=payload, reason=reason))

    async def delete_stage_instance(self, channel_id: int, *, reason: str | None = None) -> None:
        _ = await self.raw(_stage_route("DELETE", channel_id), reason=reason)

    async def send_soundboard_sound(
        self, channel_id: int, sound_id: int, *, source_guild_id: int | None = None
    ) -> None:
        """Plays a sound in a voice channel the bot is connected to. ``source_guild_id`` is
        required for sounds from another guild."""
        route = Route.of("POST", "/channels/{channel_id}/send-soundboard-sound", channel_id=channel_id)
        payload = _SoundboardPlay(
            sound_id=sound_id, source_guild_id=source_guild_id if source_guild_id is not None else UNSET
        )
        _ = await self.raw(route, json=payload)


def _stage_route(method: str, channel_id: int) -> Route:
    return Route.of(method, "/stage-instances/{channel_id}", channel_id=channel_id)
