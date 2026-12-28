import time

T0 = time.perf_counter()

import asyncio  # noqa: E402
import logging  # noqa: E402
import os  # noqa: E402
import sys  # noqa: E402
from pathlib import Path  # noqa: E402

import shoal  # noqa: E402
from shoal import commands  # noqa: E402
from shoal.rest import RestClient  # noqa: E402

sys.path.insert(0, str(Path(__file__).parent))
from common import Run, args, rest_test, watchdog  # noqa: E402

run = Run(T0, args(), "shoal")
run.imported()
options = run.options

intents = shoal.Intents.default().with_flags(guild_members=True, guild_presences=True, message_content=True)
bot = commands.Bot(
    "!",
    intents=intents,
    help_command=None,
    chunk_guilds_at_startup=False,
    shard_count=options.shards,
    rest=lambda token: RestClient(token, base_url=f"http://127.0.0.1:{options.port}/api"),
    gateway_url=f"ws://127.0.0.1:{options.port}",
)


@bot.listen()
async def on_ready() -> None:
    run.ready()


if options.listen:

    @bot.listen("message")
    async def count(_: object) -> None:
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
        assert channel is not None
        await rest_test(run, lambda: channel.fetch_message(800000000000000001))  # pyright: ignore[reportAttributeAccessIssue]
    if not options.stream:
        run.finish()


@bot.command()
async def done(ctx: commands.Context) -> None:
    run.finish()


def counts() -> dict[str, int]:
    guilds = bot.guilds
    return {
        "guilds": len(guilds),
        "members": sum(len(guild.members) for guild in guilds),
        "channels": sum(len(guild.channels) for guild in guilds),
        "roles": sum(len(guild.roles) for guild in guilds),
    }


async def main() -> None:
    run.done = asyncio.Event()
    run.spawn(watchdog(run))
    run.spawn(bot.start("bench-token"))
    _ = await run.done.wait()
    run.emit(counts())


logging.basicConfig(level=getattr(logging, os.environ.get("LOG", "WARNING")))
asyncio.run(main())
