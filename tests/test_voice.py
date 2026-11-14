from __future__ import annotations

import asyncio
from collections.abc import Awaitable
from os import PathLike

import msgspec
import pytest

from luna._native import Track, VoiceListener
from luna.errors import LunaError
from luna.events import AnyListener, VoiceServerUpdate, VoiceStateUpdate
from luna.models import User
from luna.runtime.intents import Intents
from luna.voice import VoiceManager

BOT_ID = 7
GUILD = 100
CHANNEL = 200


class FakeShards:
    def __init__(self) -> None:
        self.sent: list[tuple[int, dict[str, object]]] = []

    def send(self, shard_id: int, payload: str) -> None:
        self.sent.append((shard_id, msgspec.json.decode(payload, type=dict[str, object])))

    def shard_for_guild(self, guild_id: int) -> int:
        del guild_id
        return 0


class FakeRest:
    async def get_current_user(self) -> User:
        return User(id=BOT_ID)


class FakeDriver:
    def __init__(self) -> None:
        self.connects: list[dict[str, object]] = []
        self.left: bool = False

    async def _connect(self, info: dict[str, object]) -> None:
        self.connects.append(info)

    def connect(
        self, *, guild_id: int, channel_id: int, user_id: int, session_id: str, endpoint: str, token: str
    ) -> Awaitable[None]:
        info: dict[str, object] = {
            "guild_id": guild_id,
            "channel_id": channel_id,
            "user_id": user_id,
            "session_id": session_id,
            "endpoint": endpoint,
            "token": token,
        }
        return self._connect(info)

    def play(self, *, path: str | PathLike[str] | None = None, data: bytes | None = None) -> Awaitable[Track]:
        del path, data
        raise NotImplementedError

    async def _noop(self) -> None:
        return None

    def listen(self) -> Awaitable[VoiceListener]:
        raise NotImplementedError

    def stop(self) -> Awaitable[None]:
        return self._noop()

    def set_mute(self, mute: bool) -> Awaitable[None]:
        del mute
        return self._noop()

    async def _leave(self) -> None:
        self.left = True

    def leave(self) -> Awaitable[None]:
        return self._leave()


class FakeBot:
    def __init__(self, intents: Intents | None = None) -> None:
        self.intents: Intents = intents if intents is not None else Intents.default()
        self.listeners: list[AnyListener] = []
        self._shards: FakeShards = FakeShards()
        self._rest: FakeRest = FakeRest()

    @property
    def rest(self) -> FakeRest:
        return self._rest

    @property
    def shards(self) -> FakeShards:
        return self._shards

    @property
    def shard_ids(self) -> list[int]:
        return [0]

    def add_listener(self, listener: AnyListener) -> None:
        self.listeners.append(listener)

    async def emit(self, event: object) -> None:
        name: str = getattr(type(event), "__event_name__", "")
        for listener in self.listeners:
            if listener.event_name == name:
                await listener.invoke(event)


class Drivers:
    def __init__(self) -> None:
        self.made: list[FakeDriver] = []

    def __call__(self) -> FakeDriver:
        driver = FakeDriver()
        self.made.append(driver)
        return driver


async def _answer(bot: FakeBot, *, channel: int | None = CHANNEL) -> None:
    await asyncio.sleep(0)
    await bot.emit(VoiceStateUpdate(guild_id=GUILD, channel_id=channel, user_id=BOT_ID, session_id="session"))
    await bot.emit(VoiceServerUpdate(guild_id=GUILD, token="voice-token", endpoint=None))
    await bot.emit(VoiceServerUpdate(guild_id=GUILD, token="voice-token", endpoint="voice.discord.media:443"))


def test_join_sends_opcode_4_and_connects_with_the_gateway_answers() -> None:
    async def main() -> None:
        bot, drivers = FakeBot(), Drivers()
        voice = VoiceManager(bot, driver=drivers)
        answer = asyncio.create_task(_answer(bot))
        client = await voice.join(GUILD, CHANNEL)
        await answer

        assert bot.shards.sent == [
            (0, {"op": 4, "d": {"guild_id": "100", "channel_id": "200", "self_mute": False, "self_deaf": True}})
        ]
        assert drivers.made[0].connects == [
            {
                "guild_id": GUILD,
                "channel_id": CHANNEL,
                "user_id": BOT_ID,
                "session_id": "session",
                "endpoint": "voice.discord.media:443",
                "token": "voice-token",
            }
        ]
        assert voice.get(GUILD) is client
        assert client.connected

    asyncio.run(main())


def test_being_disconnected_by_discord_ends_the_client() -> None:
    async def main() -> None:
        bot, drivers = FakeBot(), Drivers()
        voice = VoiceManager(bot, driver=drivers)
        answer = asyncio.create_task(_answer(bot))
        client = await voice.join(GUILD, CHANNEL)
        await answer

        await bot.emit(VoiceStateUpdate(guild_id=GUILD, channel_id=None, user_id=BOT_ID, session_id="session"))
        assert not client.connected
        assert drivers.made[0].left

    asyncio.run(main())


def test_other_users_voice_states_are_ignored() -> None:
    async def main() -> None:
        bot = FakeBot()
        voice = VoiceManager(bot, driver=Drivers())
        join = asyncio.create_task(voice.join(GUILD, CHANNEL, handshake_timeout=0.2))
        await asyncio.sleep(0)
        await bot.emit(VoiceStateUpdate(guild_id=GUILD, channel_id=CHANNEL, user_id=999, session_id="theirs"))
        await bot.emit(VoiceServerUpdate(guild_id=GUILD, token="t", endpoint="voice.discord.media:443"))
        with pytest.raises(TimeoutError):
            _ = await join
        assert bot.shards.sent[-1][1]["d"] == {
            "guild_id": "100",
            "channel_id": None,
            "self_mute": False,
            "self_deaf": False,
        }, "a timed out join leaves again"

    asyncio.run(main())


def test_join_needs_the_voice_states_intent() -> None:
    async def main() -> None:
        voice = VoiceManager(FakeBot(Intents.default() & ~Intents.GUILD_VOICE_STATES), driver=Drivers())
        with pytest.raises(LunaError, match="GUILD_VOICE_STATES"):
            _ = await voice.join(GUILD, CHANNEL)

    asyncio.run(main())
