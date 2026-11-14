"""Code shown in docs/voice.md; tests/test_docs_snippets.py checks it."""

from __future__ import annotations

import os

from luna import Bot, Cog, Context, Intents
from luna.commands import guild_only, hybrid_command


def make_bot() -> Bot:
    # [docs:intents]
    return Bot(os.environ["DISCORD_TOKEN"], intents=Intents.default() | Intents.GUILD_VOICE_STATES)
    # [/docs:intents]


async def play_once(bot: Bot, guild_id: int, channel_id: int) -> str:
    # [docs:play]
    client = await bot.voice.join(guild_id, channel_id)
    track = await client.play("song.mp3")  # a path or the file's bytes
    outcome = await track.ended()  # "finished", "stopped" or "failed"
    await client.leave()
    # [/docs:play]
    return outcome


async def seconds_spoken(bot: Bot, guild_id: int, channel_id: int, consenting: list[int]) -> dict[int, float]:
    spoken: dict[int, float] = {}
    # [docs:listen]
    client = await bot.voice.join(guild_id, channel_id, self_deaf=False)
    listener = await client.listen()
    listener.allow(consenting)

    while heard := await listener.next():
        user_id, pcm = heard  # 16-bit mono at listener.sample_rate (16 kHz)
        spoken[user_id] = spoken.get(user_id, 0) + len(pcm) / 2 / listener.sample_rate
    # [/docs:listen]
    return spoken


# [docs:cog]
class Music(Cog[Bot]):
    @guild_only()
    @hybrid_command(description="Play the intro jingle here")
    async def jingle(self, ctx: Context[Bot], channel_id: int) -> None:
        assert ctx.guild_id is not None
        client = await ctx.bot.voice.join(ctx.guild_id, channel_id)
        track = await client.play("assets/jingle.ogg")
        _ = await ctx.send("Playing.")
        if await track.ended() == "failed":
            _ = await ctx.send("Couldn't play the file.")

    @guild_only()
    @hybrid_command(description="Stop and leave")
    async def leave(self, ctx: Context[Bot]) -> None:
        assert ctx.guild_id is not None
        if (client := ctx.bot.voice.get(ctx.guild_id)) is not None:
            await client.stop()
            await client.leave()
        _ = await ctx.send("Bye.")


# [/docs:cog]
