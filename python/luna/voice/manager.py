"""The gateway half of voice connections.

Joining sends a voice state update (opcode 4) on the guild's shard. Discord answers with a
``VOICE_STATE_UPDATE`` holding this bot's voice ``session_id`` and a ``VOICE_SERVER_UPDATE``
holding the server's ``endpoint`` and ``token``; with both, the Rust driver connects. Later
updates move the connection when a moderator drags the bot or Discord changes servers, and
end it when the bot is disconnected.
"""

from __future__ import annotations

import asyncio
import contextlib
import logging
from collections.abc import Callable
from dataclasses import dataclass, field
from typing import Protocol

import msgspec

from luna._native import VoiceCall
from luna.errors import LunaError, VoiceError
from luna.events import AnyListener, Listener, VoiceServerUpdate, VoiceStateUpdate
from luna.models import User
from luna.runtime.intents import Intents
from luna.voice.client import VoiceClient, VoiceDriver

__all__ = ("VoiceHost", "VoiceManager")

_log = logging.getLogger("luna.voice")

_VOICE_STATE_UPDATE = 4


class _Shards(Protocol):
    def send(self, shard_id: int, payload: str) -> None: ...
    def shard_for_guild(self, guild_id: int) -> int: ...


class _CurrentUser(Protocol):
    async def get_current_user(self) -> User: ...


class VoiceHost(Protocol):
    """What the manager needs from the bot."""

    intents: Intents

    @property
    def rest(self) -> _CurrentUser: ...

    @property
    def shards(self) -> _Shards: ...

    @property
    def shard_ids(self) -> list[int]: ...

    def add_listener(self, listener: AnyListener) -> None: ...


class _VoiceStateCommand(msgspec.Struct):
    guild_id: str
    channel_id: str | None
    self_mute: bool
    self_deaf: bool


class _Command(msgspec.Struct):
    op: int
    d: _VoiceStateCommand


@dataclass
class _Server:
    endpoint: str
    token: str


@dataclass
class _Guild:
    """What the gateway last said about this bot's voice state in one guild."""

    channel_id: int | None = None
    session_id: str | None = None
    server: _Server | None = None
    changed: asyncio.Event = field(default_factory=asyncio.Event)


class VoiceManager:
    """``bot.voice``: joins, moves and leaves voice channels."""

    __slots__: tuple[str, ...] = ("_bot", "_clients", "_driver", "_guilds", "_locks", "_user_id")

    _bot: VoiceHost
    _driver: Callable[[], VoiceDriver]
    _clients: dict[int, VoiceClient]
    _guilds: dict[int, _Guild]
    _locks: dict[int, asyncio.Lock]
    _user_id: int | None

    def __init__(self, bot: VoiceHost, *, driver: Callable[[], VoiceDriver] = VoiceCall) -> None:
        self._bot = bot
        self._driver = driver
        self._clients = {}
        self._guilds = {}
        self._locks = {}
        self._user_id = None
        bot.add_listener(Listener(VoiceStateUpdate, self._on_state))
        bot.add_listener(Listener(VoiceServerUpdate, self._on_server))

    def get(self, guild_id: int) -> VoiceClient | None:
        return self._clients.get(guild_id)

    @property
    def clients(self) -> list[VoiceClient]:
        return list(self._clients.values())

    async def join(
        self,
        guild_id: int,
        channel_id: int,
        *,
        self_mute: bool = False,
        self_deaf: bool = True,
        handshake_timeout: float = 10.0,
    ) -> VoiceClient:
        """Connects to ``channel_id``, or moves there if already connected in this guild.

        Needs the ``GUILD_VOICE_STATES`` intent, and the guild must be on a shard this process
        runs. Raises :class:`TimeoutError` if Discord does not answer within ``handshake_timeout``.
        """
        if not self._bot.intents & Intents.GUILD_VOICE_STATES:
            raise LunaError("voice needs the GUILD_VOICE_STATES intent")
        shard = self._bot.shards.shard_for_guild(guild_id)
        if shard not in self._bot.shard_ids:
            raise LunaError(f"guild {guild_id} is on shard {shard}, which another process runs")
        user_id = await self._own_id()
        async with self._lock(guild_id):
            client = self._clients.get(guild_id)
            state = self._guilds.setdefault(guild_id, _Guild())
            if client is None:
                # A fresh join must not reuse a session or token from an earlier connection.
                state.session_id = None
                state.server = None
            state.changed.clear()
            self._send(shard, guild_id, channel_id, self_mute=self_mute, self_deaf=self_deaf)
            try:
                session_id, server = await asyncio.wait_for(self._ready(state, channel_id), handshake_timeout)
            except TimeoutError:
                if client is None:
                    self._send(shard, guild_id, None, self_mute=False, self_deaf=False)
                raise
            call = client.call if client is not None else self._driver()
            await call.connect(
                guild_id=guild_id,
                channel_id=channel_id,
                user_id=user_id,
                session_id=session_id,
                endpoint=server.endpoint,
                token=server.token,
            )
            if client is None:
                client = self._clients[guild_id] = VoiceClient(self, guild_id, channel_id, call)
            client.channel_id = channel_id
            return client

    async def leave(self, guild_id: int) -> None:
        async with self._lock(guild_id):
            client = self._clients.pop(guild_id, None)
            _ = self._guilds.pop(guild_id, None)
            if client is not None:
                await client.call.leave()
            shard = self._bot.shards.shard_for_guild(guild_id)
            if shard in self._bot.shard_ids:
                self._send(shard, guild_id, None, self_mute=False, self_deaf=False)

    async def leave_all(self) -> None:
        """Disconnects everywhere. The bot calls this before it hands over or closes, because a
        voice connection cannot move to another process."""
        for guild_id in list(self._clients):
            with contextlib.suppress(LunaError):
                await self.leave(guild_id)

    @staticmethod
    async def _ready(state: _Guild, channel_id: int) -> tuple[str, _Server]:
        """Waits until the gateway has put the bot in ``channel_id`` and named a server."""
        while True:
            session_id, server = state.session_id, state.server
            if state.channel_id == channel_id and session_id is not None and server is not None:
                return session_id, server
            _ = await state.changed.wait()
            state.changed.clear()

    def _busy(self, guild_id: int) -> bool:
        lock = self._locks.get(guild_id)
        return lock is not None and lock.locked()

    def _lock(self, guild_id: int) -> asyncio.Lock:
        return self._locks.setdefault(guild_id, asyncio.Lock())

    async def _own_id(self) -> int:
        if self._user_id is None:
            self._user_id = (await self._bot.rest.get_current_user()).id
        return self._user_id

    def _send(self, shard: int, guild_id: int, channel_id: int | None, *, self_mute: bool, self_deaf: bool) -> None:
        command = _VoiceStateCommand(
            guild_id=str(guild_id),
            channel_id=str(channel_id) if channel_id is not None else None,
            self_mute=self_mute,
            self_deaf=self_deaf,
        )
        payload = msgspec.json.encode(_Command(op=_VOICE_STATE_UPDATE, d=command)).decode()
        self._bot.shards.send(shard, payload)

    async def _on_state(self, event: VoiceStateUpdate) -> None:
        if event.guild_id is None or event.user_id != self._user_id:
            return
        state = self._guilds.get(event.guild_id)
        if state is None:
            return
        state.channel_id = event.channel_id
        state.session_id = event.session_id or None
        state.changed.set()
        client = self._clients.get(event.guild_id)
        if client is None or self._busy(event.guild_id):
            return
        if event.channel_id is None:
            _log.info("disconnected from voice in guild %d", event.guild_id)
            _ = self._clients.pop(event.guild_id, None)
            _ = self._guilds.pop(event.guild_id, None)
            await client.call.leave()
        elif event.channel_id != client.channel_id:
            client.channel_id = event.channel_id
            await self._reconnect(event.guild_id)

    async def _on_server(self, event: VoiceServerUpdate) -> None:
        state = self._guilds.get(event.guild_id)
        if state is None or event.endpoint is None:
            # A null endpoint means Discord is still allocating a server; another update follows.
            return
        state.server = _Server(endpoint=event.endpoint, token=event.token)
        state.changed.set()
        if event.guild_id in self._clients and not self._busy(event.guild_id):
            await self._reconnect(event.guild_id)

    async def _reconnect(self, guild_id: int) -> None:
        """Follows a move or server change that this process did not request."""
        client = self._clients.get(guild_id)
        state = self._guilds.get(guild_id)
        if client is None or state is None or state.server is None or state.session_id is None:
            return
        async with self._lock(guild_id):
            try:
                await client.call.connect(
                    guild_id=guild_id,
                    channel_id=client.channel_id,
                    user_id=await self._own_id(),
                    session_id=state.session_id,
                    endpoint=state.server.endpoint,
                    token=state.server.token,
                )
            except VoiceError as e:
                _log.warning("voice reconnect in guild %d failed: %s", guild_id, e)
