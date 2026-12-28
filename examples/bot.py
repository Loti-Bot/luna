"""A small bot showing the main pieces.

Run with ``DISCORD_TOKEN=... uv run python examples/bot.py``, or under the supervisor:
``uv run luna-supervisor --clusters 2 -- python examples/bot.py``.
"""

from __future__ import annotations

import logging
import os
from pathlib import Path
from typing import Annotated, override

from luna import Bot, CachePolicy, Cog, Context, Embed, Intents, Limit, Permissions, SnapshotConfig, User
from luna.commands import CommandError, Option, cooldown, has_permissions, hybrid_command, hybrid_group, listen
from luna.events import GuildCreate, LoopBlocked, MessageCreate, ShardStatus
from luna.metrics import MetricsSink, PostHogSink, PrometheusSink
from luna.models import EmbedField, EmbedImage

log = logging.getLogger("example")


class General(Cog[Bot]):
    def __init__(self, bot: Bot) -> None:
        self.bot: Bot = bot

    @cooldown(1, 5)
    @hybrid_command(description="Check the bot's latency")
    async def ping(self, ctx: Context[Bot]) -> None:
        latencies = [shard.latency for shard in ctx.bot.shards.shards() if shard.latency is not None]
        average = sum(latencies) / len(latencies) * 1000 if latencies else 0.0
        _ = await ctx.send(f"Pong! {average:.0f} ms across {len(latencies)} shards")

    @hybrid_command(description="Show someone's avatar")
    async def avatar(self, ctx: Context[Bot], user: User | None = None) -> None:
        target = user or ctx.author
        url = target.avatar_url()
        embed = Embed(
            title=target.display_name,
            url=url,
            image=EmbedImage(url=url),
            fields=[EmbedField(name="meow", value="test", inline=True)],
        )
        _ = await ctx.send(embed=embed)

    @hybrid_group(description="Moderation tools", guild_only=True)
    async def mod(self, ctx: Context[Bot]) -> None:
        _ = await ctx.send("Subcommands: purge")

    @has_permissions(Permissions.MANAGE_MESSAGES)
    @mod.command(description="Delete recent messages")
    async def purge(
        self,
        ctx: Context[Bot],
        amount: Annotated[int, Option(description="How many", min_value=1, max_value=100)],
    ) -> None:
        await ctx.defer(ephemeral=True)
        _ = await ctx.send(f"Would delete {amount} messages in <#{ctx.channel_id}>", ephemeral=True)

    @listen(GuildCreate)
    async def on_guild(self, event: GuildCreate) -> None:
        log.info("guild %s (%d members) on shard %d", event.name, event.member_count, event.shard_id)

    @override
    async def cog_command_error(self, ctx: Context[Bot], error: CommandError) -> bool:
        _ = await ctx.send(f"That didn't work: {error}", ephemeral=True)
        return True


class ExampleBot(Bot):
    @override
    async def setup_hook(self) -> None:
        await self.add_cog(General(self))


def main() -> None:
    logging.basicConfig(level=logging.INFO)
    metrics: list[MetricsSink] = [PrometheusSink(port=9464)]
    posthog_key = os.environ.get("POSTHOG_API_KEY")
    if posthog_key:
        metrics.append(PostHogSink(posthog_key))

    bot = ExampleBot(
        os.environ["DISCORD_TOKEN"],
        intents=Intents.default() | Intents.MESSAGE_CONTENT,
        prefix="!",
        cache=CachePolicy(members=Limit.at_most(50_000, ttl=3600), messages=Limit.off(), messages_per_channel=None),
        snapshot=SnapshotConfig(path=Path(".luna") / f"cluster-{os.environ.get('LUNA_CLUSTER_ID', '0')}.snap"),
        redis_url=os.environ.get("REDIS_URL"),
        metrics=metrics,
    )

    @bot.listen(MessageCreate)
    async def on_message(event: MessageCreate) -> None:
        if event.content == "hello luna":
            _ = await bot.rest.add_reaction(event.channel_id, event.id, "\N{WAVING HAND SIGN}")

    @bot.listen(ShardStatus)
    async def on_shard(event: ShardStatus) -> None:
        log.info("shard %d is %s", event.shard_id, event.status)

    @bot.listen(LoopBlocked)
    async def on_block(event: LoopBlocked) -> None:
        log.warning("blocked %.2fs at %s", event.duration, event.location)

    bot.run()


if __name__ == "__main__":
    main()
