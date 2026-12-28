import time

T0 = time.perf_counter()

import asyncio  # noqa: E402
import sys  # noqa: E402
from pathlib import Path  # noqa: E402

import luna.runtime.bot as luna_bot  # noqa: E402
from luna import Bot, CachePolicy, Context, Intents, Limit, RestConfig, ShardConfig  # noqa: E402
from luna.events import MessageCreate, Ready  # noqa: E402

sys.path.insert(0, str(Path(__file__).parent))
from common import Run, args, latency_summary, rest_test, watchdog  # noqa: E402

run = Run(T0, args(), "luna")
run.imported()
options = run.options

# Bot.connect always dials wss://gateway.discord.gg; point it at the fake gateway instead.
_Manager = luna_bot.ShardManager


def _manager(*positional, **kwargs):  # noqa: ANN002, ANN003, ANN202
    kwargs["gateway_url"] = f"ws://127.0.0.1:{options.port}"
    return _Manager(*positional, **kwargs)


luna_bot.ShardManager = _manager  # pyright: ignore[reportAttributeAccessIssue]

intents = Intents.default() | Intents.GUILD_MEMBERS | Intents.GUILD_PRESENCES | Intents.MESSAGE_CONTENT
bot = Bot(
    "bench-token",
    intents=intents,
    prefix="!",
    # Every library caches every member here; Luna's default caps members and users at 100k.
    cache=CachePolicy(users=Limit.unbounded(), members=Limit.unbounded()),
    shards=ShardConfig(count=options.shards),
    rest=RestConfig(base_url=f"http://127.0.0.1:{options.port}/api/v10"),
    sync_commands=False,
)


dispatch_ns: list[int] = []
if options.latency:
    # Times each decoded frame until its handlers are scheduled, before user code runs.
    # Counting starts after !mark, so startup GUILD_CREATEs do not mix into the distribution.
    _on_dispatch = bot._on_dispatch  # noqa: SLF001
    _ns = time.perf_counter_ns

    async def _timed(event):  # noqa: ANN001, ANN202
        if run.report.get("mark_s") is None:
            return await _on_dispatch(event)
        started_ns = _ns()
        await _on_dispatch(event)
        dispatch_ns.append(_ns() - started_ns)
        return None

    bot._on_dispatch = _timed  # noqa: SLF001  # pyright: ignore[reportAttributeAccessIssue]


@bot.listen(Ready)
async def on_ready(_: Ready) -> None:
    run.ready()


if options.listen:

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
    if options.rest:
        await rest_test(run, lambda: bot.rest.get_message(options.channel, 800000000000000001))
    if not options.stream:
        run.finish()


@bot.command()
async def done(ctx: Context[Bot]) -> None:
    run.finish()


def counts() -> dict[str, int]:
    cache = bot.cache
    guild_ids = cache.guild_ids()
    return {
        "guilds": len(guild_ids),
        "members": sum(len(cache.guild_members(guild_id)) for guild_id in guild_ids),
        "channels": sum(len(cache.guild_channels(guild_id)) for guild_id in guild_ids),
        "roles": sum(len(cache.guild_roles(guild_id)) for guild_id in guild_ids),
    }


async def main() -> None:
    run.done = asyncio.Event()
    watch = asyncio.create_task(watchdog(run))
    await bot.prepare()
    await bot.connect()
    _ = await run.done.wait()
    if dispatch_ns:
        run.report["dispatch"] = latency_summary(dispatch_ns)
    _ = watch.cancel()
    run.emit(counts())


asyncio.run(main())
