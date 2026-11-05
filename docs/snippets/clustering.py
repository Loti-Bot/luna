"""Code shown in docs/clustering.md; tests/test_docs_snippets.py checks it."""

from __future__ import annotations

import os
from collections.abc import Sequence
from pathlib import Path
from typing import override

import msgspec

from luna import Bot, SnapshotConfig
from luna.cluster import AutoScalePolicy, AutoScaler, ClusterMessage, Supervisor
from luna.errors import ClusterRequestError
from luna.rest import HTTPClient


# [docs:snapshot]
def make_bot() -> Bot:
    cluster = os.environ.get("LUNA_CLUSTER_ID", "0")
    return Bot(
        os.environ["DISCORD_TOKEN"],
        snapshot=SnapshotConfig(
            path=Path(".luna") / f"cluster-{cluster}.snap",
            key=os.environ["LUNA_SNAPSHOT_KEY"].encode(),  # at least 32 secret bytes; signs the file
        ),
        redis_url=os.environ.get("REDIS_URL"),  # shares identify limits and frozen sessions between hosts
    )


# [/docs:snapshot]


# [docs:mesh]
class MemberInfo(msgspec.Struct):
    nick: str | None
    roles: list[int]


def add_handlers(bot: Bot) -> None:
    @bot.cluster.handler("guild_count")
    async def guild_count(message: ClusterMessage) -> int:
        del message
        return len(bot.cache.guild_ids())

    @bot.cluster.handler("member")
    async def member(message: ClusterMessage) -> MemberInfo:
        guild_id, user_id = message.decode(tuple[int, int])
        cached = bot.cache.member(guild_id, user_id)
        if cached is None:
            # Raising reaches the caller as a ClusterRequestError carrying this message.
            raise LookupError(f"member {user_id} is not cached")
        return MemberInfo(cached.nick, list(cached.roles))


async def total_guilds(bot: Bot) -> int:
    counts = await bot.cluster.broadcast("guild_count", type=int)  # {cluster: int | ClusterRequestError}
    return sum(count for count in counts.values() if not isinstance(count, ClusterRequestError))


async def member_info(bot: Bot, guild_id: int, user_id: int) -> MemberInfo | None:
    try:
        # Asks only the cluster whose shard holds the guild.
        return await bot.cluster.request_guild(guild_id, "member", [guild_id, user_id], type=MemberInfo)
    except ClusterRequestError:
        return None


async def invalidate(bot: Bot, guild_id: int) -> None:
    _ = await bot.cluster.publish("invalidate", {"guild": guild_id})  # fire and forget, every cluster


# [/docs:mesh]


# [docs:operator]
class MyBot(Bot):
    @override
    async def on_supervisor_command(self, name: str, args: Sequence[str]) -> str:
        if name == "reload":
            for extension in args:
                await self.reload_extension(extension)
            return f"reloaded {', '.join(args)}"
        return await super().on_supervisor_command(name, args)


async def reload_everywhere(supervisor: Supervisor) -> None:
    replies = await supervisor.forward("reload", ["cogs.music"])  # {cluster: reply}
    del replies


# [/docs:operator]


# [docs:autoscale]
async def autoscale(supervisor: Supervisor, rest: HTTPClient) -> None:
    policy = AutoScalePolicy(shards_per_cluster=16, headroom=0.25, max_shards=512)
    await AutoScaler(supervisor, rest.get_gateway_bot, policy).run()


# [/docs:autoscale]
