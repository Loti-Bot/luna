import time

T0 = time.perf_counter()

import asyncio  # noqa: E402
import logging  # noqa: E402
import sys  # noqa: E402
from pathlib import Path  # noqa: E402

import shoal  # noqa: E402
from shoal import commands  # noqa: E402
from shoal.rest import RestClient  # noqa: E402

sys.path.insert(0, str(Path(__file__).parent))
from common import Run, args, rest_test, watchdog  # noqa: E402

run = Run(T0, args(), "shoal")
run.imported()
a = run.a

intents = shoal.Intents.default().with_flags(guild_members=True, guild_presences=True, message_content=True)
bot = commands.Bot(
    "!",
    intents=intents,
    help_command=None,
    chunk_guilds_at_startup=False,
    shard_count=a.shards,
    rest=lambda token: RestClient(token, base_url=f"http://127.0.0.1:{a.port}/api"),
    gateway_url=f"ws://127.0.0.1:{a.port}",
)


@bot.listen()
async def on_ready() -> None:
    run.ready()


if a.listen:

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
    if a.rest:
        channel = bot.get_channel(a.channel)
        assert channel is not None
        await rest_test(run, lambda: channel.fetch_message(800000000000000001))  # pyright: ignore[reportAttributeAccessIssue]
    if not a.stream:
        run.finish()


@bot.command()
async def done(ctx: commands.Context) -> None:
    run.finish()


def counts() -> dict[str, int]:
    gs = bot.guilds
    return {
        "guilds": len(gs),
        "members": sum(len(g.members) for g in gs),
        "channels": sum(len(g.channels) for g in gs),
        "roles": sum(len(g.roles) for g in gs),
    }


async def main() -> None:
    run.done = asyncio.Event()
    _ = asyncio.create_task(watchdog(run))
    _ = asyncio.create_task(bot.start("bench-token"))
    _ = await run.done.wait()
    run.emit(counts())


logging.basicConfig(level=getattr(logging, __import__("os").environ.get("LOG", "WARNING")))
asyncio.run(main())
