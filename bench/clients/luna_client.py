import time

T0 = time.perf_counter()

import asyncio  # noqa: E402
import sys  # noqa: E402
from pathlib import Path  # noqa: E402

from luna import Bot, CachePolicy, Context, Intents, Limit, RestConfig, ShardConfig  # noqa: E402
from luna.events import MessageCreate, Ready  # noqa: E402
import luna.runtime.bot as luna_bot  # noqa: E402

sys.path.insert(0, str(Path(__file__).parent))
from common import Run, args, rest_test, watchdog  # noqa: E402

run = Run(T0, args(), "luna")
run.imported()
a = run.a

# Bot.connect always dials wss://gateway.discord.gg; point it at the fake gateway instead.
_Manager = luna_bot.ShardManager


def _manager(*p, **kw):  # noqa: ANN002, ANN003, ANN202
    kw["gateway_url"] = f"ws://127.0.0.1:{a.port}"
    return _Manager(*p, **kw)


luna_bot.ShardManager = _manager  # pyright: ignore[reportAttributeAccessIssue]

intents = Intents.default() | Intents.GUILD_MEMBERS | Intents.GUILD_PRESENCES | Intents.MESSAGE_CONTENT
bot = Bot(
    "bench-token",
    intents=intents,
    prefix="!",
    # Every library caches every member here; Luna's default caps members and users at 100k.
    cache=CachePolicy(users=Limit.unbounded(), members=Limit.unbounded()),
    shards=ShardConfig(count=a.shards),
    rest=RestConfig(base_url=f"http://127.0.0.1:{a.port}/api/v10"),
    sync_commands=False,
)


@bot.listen(Ready)
async def on_ready(_: Ready) -> None:
    run.ready()


if a.listen:

    @bot.listen(MessageCreate)
    async def on_message(_: MessageCreate) -> None:
        run.messages += 1


@bot.command()
async def ping(ctx: Context[Bot]) -> None:
    run.pings += 1


@bot.command()
async def mark(ctx: Context[Bot]) -> None:
    if not run.mark():
        return
    if a.rest:
        await rest_test(run, lambda: bot.rest.get_message(a.channel, 800000000000000001))
    if not a.stream:
        run.finish()


@bot.command()
async def done(ctx: Context[Bot]) -> None:
    run.finish()


def counts() -> dict[str, int]:
    c = bot.cache
    ids = c.guild_ids()
    return {
        "guilds": len(ids),
        "members": sum(len(c.guild_members(g)) for g in ids),
        "channels": sum(len(c.guild_channels(g)) for g in ids),
        "roles": sum(len(c.guild_roles(g)) for g in ids),
    }


async def main() -> None:
    run.done = asyncio.Event()
    _ = asyncio.create_task(watchdog(run))
    await bot.prepare()
    await bot.connect()
    _ = await run.done.wait()
    run.emit(counts())


asyncio.run(main())
