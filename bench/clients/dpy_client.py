import time

T0 = time.perf_counter()

import asyncio  # noqa: E402
import logging  # noqa: E402
import os  # noqa: E402
import sys  # noqa: E402
from pathlib import Path  # noqa: E402

import discord  # noqa: E402
import discord.gateway  # noqa: E402
import discord.http  # noqa: E402
import yarl  # noqa: E402
from discord.ext import commands  # noqa: E402

sys.path.insert(0, str(Path(__file__).parent))
from common import Run, args, rest_test, watchdog  # noqa: E402

run = Run(T0, args(), "discord.py")
run.imported()
options = run.options

discord.http.Route.BASE = f"http://127.0.0.1:{options.port}/api/v10"
discord.gateway.DiscordWebSocket.DEFAULT_GATEWAY = yarl.URL(f"ws://127.0.0.1:{options.port}/")

intents = discord.Intents.default()
intents.members = True
intents.presences = True
intents.message_content = True
bot_type = commands.AutoShardedBot if options.shards > 1 else commands.Bot
bot = bot_type(command_prefix="!", intents=intents, chunk_guilds_at_startup=False, help_command=None)


@bot.event
async def on_ready() -> None:
    run.ready()


if options.listen:

    @bot.listen("on_message")
    async def count(_: discord.Message) -> None:
        run.messages += 1


@bot.command()
async def ping(ctx: commands.Context) -> None:
    run.pings += 1


@bot.command()
async def mark(ctx: commands.Context) -> None:
    if not run.mark():
        return
    if options.rest:
        channel = bot.get_channel(options.channel)
        assert isinstance(channel, discord.TextChannel)
        await rest_test(run, lambda: channel.fetch_message(800000000000000001))
    if not options.stream:
        run.finish()


@bot.command()
async def done(ctx: commands.Context) -> None:
    run.finish()


def counts() -> dict[str, int]:
    return {
        "guilds": len(bot.guilds),
        "members": sum(len(guild.members) for guild in bot.guilds),
        "channels": sum(len(guild.channels) for guild in bot.guilds),
        "roles": sum(len(guild.roles) for guild in bot.guilds),
    }


async def main() -> None:
    run.done = asyncio.Event()
    run.spawn(watchdog(run))
    async with bot:
        run.spawn(bot.start("bench-token"))
        _ = await run.done.wait()
        run.emit(counts())


logging.basicConfig(level=getattr(logging, os.environ.get("LOG", "WARNING")))
asyncio.run(main())
