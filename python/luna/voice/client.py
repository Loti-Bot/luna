from __future__ import annotations

from collections.abc import Awaitable
from os import PathLike
from typing import Protocol

from luna._native import Track, VoiceListener

__all__ = ("VoiceClient", "VoiceDriver")


class VoiceDriver(Protocol):
    """The voice connection driver; :class:`luna._native.VoiceCall` in production."""

    def connect(
        self, *, guild_id: int, channel_id: int, user_id: int, session_id: str, endpoint: str, token: str
    ) -> Awaitable[None]: ...
    def play(self, *, path: str | PathLike[str] | None = None, data: bytes | None = None) -> Awaitable[Track]: ...
    def listen(self) -> Awaitable[VoiceListener]: ...
    def stop(self) -> Awaitable[None]: ...
    def set_mute(self, mute: bool) -> Awaitable[None]: ...
    def leave(self) -> Awaitable[None]: ...


class _Owner(Protocol):
    """The parts of :class:`~luna.voice.VoiceManager` a client calls back into."""

    def get(self, guild_id: int) -> VoiceClient | None: ...

    async def join(self, guild_id: int, channel_id: int) -> VoiceClient: ...

    async def leave(self, guild_id: int) -> None: ...


type AudioSource = str | PathLike[str] | bytes
"""A file path, or the encoded file's bytes. The format is detected, not taken from the name."""


class VoiceClient:
    """The bot's connection to a voice channel in one guild. Get one from ``bot.voice.join``."""

    __slots__: tuple[str, ...] = ("_manager", "call", "channel_id", "guild_id")

    guild_id: int
    channel_id: int
    call: VoiceDriver
    """The Rust voice driver behind this connection."""
    _manager: _Owner

    def __init__(self, manager: _Owner, guild_id: int, channel_id: int, call: VoiceDriver) -> None:
        self._manager = manager
        self.guild_id = guild_id
        self.channel_id = channel_id
        self.call = call

    @property
    def connected(self) -> bool:
        return self._manager.get(self.guild_id) is self

    async def play(self, source: AudioSource) -> Track:
        """Starts playing ``source``, replacing the current track. Await ``track.ended()`` to
        know when it is over."""
        if isinstance(source, bytes):
            return await self.call.play(data=source)
        return await self.call.play(path=source)

    async def listen(self) -> VoiceListener:
        """Starts hearing the channel. ``listener.allow(user_ids)`` names who may be heard;
        everyone else's audio is dropped undecoded, and nobody is heard until it is called.
        ``await listener.next()`` gives ``(user_id, pcm)`` per utterance: 16-bit mono at
        ``listener.sample_rate``. Join with ``self_deaf=False``, or Discord sends no audio."""
        return await self.call.listen()

    async def stop(self) -> None:
        await self.call.stop()

    async def set_mute(self, mute: bool) -> None:
        """Stops sending audio without leaving; tracks keep advancing."""
        await self.call.set_mute(mute)

    async def move(self, channel_id: int) -> None:
        """Moves to another voice channel in the same guild."""
        _ = await self._manager.join(self.guild_id, channel_id)

    async def leave(self) -> None:
        await self._manager.leave(self.guild_id)
