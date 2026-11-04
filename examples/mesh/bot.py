"""A bot whose clusters run on different clouds, share one database and talk over the Luna mesh.

``deploy.py`` puts this file on every server. Each worker learns where it runs from
``LUNA_REGION`` (e.g. ``aws/us-east-1``) and its database from ``DATABASE_URL``.

The database and the mesh do different jobs:

- **The database** is the source of truth every cluster shares: XP per member and a global
  blocklist. Writes are atomic in the database (``MemberXp.xp + 15``), so clusters never
  read-modify-write and never overwrite each other.
- **The mesh** keeps the clusters in step. A blocklist change is written once, then published so
  every cluster reloads its in-memory copy at once, instead of each one polling the database on
  every message.

Commands:

- ``!rank [user]``: XP from the shared database
- ``!top`` / ``!globaltop``: this server's or the whole bot's leaderboard, each one query
- ``!block <user> [reason]`` / ``!unblock <user>`` (owners): global blocklist, applied by every
  cluster right away
- ``!clusters``: every cluster's region, shards, guilds and XP written, over one broadcast
- ``!meshping``: round-trip time from this cluster to every other one
- ``!whereis <guild id>``: asks only the cluster that owns the guild

Run it alone (``DISCORD_TOKEN=... python examples/mesh/bot.py``) and it is one cluster with a
local SQLite file. Spread over servers, every cluster must reach the same database: Postgres or
Scylla, not ``sqlite://`` (each server would get its own file).
"""

from __future__ import annotations

import logging
import os
import platform
import time
from typing import final, override

import msgspec

from luna import Bot, Cog, Context, Embed, Intents, User
from luna.cluster import ClusterMessage
from luna.commands import guild_only, hybrid_command, is_owner, listen
from luna.database import Database, Indexed, Model, PrimaryKey, Table, desc
from luna.errors import ClusterRequestError
from luna.events import MessageCreate
from luna.models import EmbedField

log = logging.getLogger("mesh-example")
REGION = os.environ.get("LUNA_REGION", "local")
DATABASE_URL = os.environ.get("DATABASE_URL", "sqlite://mesh-example.db")
XP_PER_MESSAGE = 15
XP_COOLDOWN = 60.0


# Database


class MemberXp(Model, primary_key=("guild_id", "user_id")):
    guild_id: int
    user_id: int
    xp: Indexed[int] = 0
    messages: int = 0


class Blocked(Model):
    user_id: PrimaryKey[int]
    reason: str = ""
    by: int = 0


@final
class Db(Database):
    xp = Table(MemberXp)
    blocked = Table(Blocked)


# Mesh payloads


class ClusterStats(msgspec.Struct):
    cluster: int
    region: str
    host: str
    shards: list[int]
    guilds: int
    members: int
    latency_ms: float | None
    xp_writes: int


class GuildLocation(msgspec.Struct):
    cluster: int
    region: str
    name: str | None
    """``None`` when the owning cluster has not cached the guild (the bot is not in it)."""
    members: int


class MeshCog(Cog["MeshBot"]):
    def __init__(self, bot: MeshBot) -> None:
        self.bot: MeshBot = bot

    # XP: written by whichever cluster owns the guild, read by anyone

    @listen(MessageCreate)
    async def award_xp(self, message: MessageCreate) -> None:
        bot = self.bot
        if message.guild_id is None or message.author.bot or message.author.id in bot.blocked:
            return
        key = (message.guild_id, message.author.id)
        now = time.monotonic()
        # Only this cluster sees this guild's messages, so a local cooldown is exact.
        if now - bot.last_award.get(key, -XP_COOLDOWN) < XP_COOLDOWN:
            return
        bot.last_award[key] = now
        first = MemberXp(guild_id=key[0], user_id=key[1], xp=XP_PER_MESSAGE, messages=1)
        _ = await bot.db.xp.upsert(first, xp=MemberXp.xp + XP_PER_MESSAGE, messages=MemberXp.messages + 1)
        bot.xp_writes += 1

    @guild_only()
    @hybrid_command(description="Your XP, or someone else's")
    async def rank(self, ctx: Context[MeshBot], user: User | None = None) -> None:
        assert ctx.guild_id is not None
        target = user or ctx.author
        record = await self.bot.db.xp.get((ctx.guild_id, target.id))
        if record is None:
            _ = await ctx.send(f"{target.display_name} has no XP here yet")
            return
        above = await self.bot.db.xp.where(MemberXp.guild_id == ctx.guild_id, MemberXp.xp > record.xp).count()
        _ = await ctx.send(f"{target.display_name}: {record.xp} XP, rank #{above + 1}, {record.messages} messages")

    @guild_only()
    @hybrid_command(description="This server's top members")
    async def top(self, ctx: Context[MeshBot]) -> None:
        assert ctx.guild_id is not None
        rows = await self.bot.db.xp.where(MemberXp.guild_id == ctx.guild_id).order_by(desc(MemberXp.xp)).limit(10)
        _ = await ctx.send(_board("This server", rows))

    @hybrid_command(description="The top members across every server and cluster")
    async def globaltop(self, ctx: Context[MeshBot]) -> None:
        # One query: every cluster writes to the same database, so no fan-out is needed.
        rows = await self.bot.db.xp.order_by(desc(MemberXp.xp)).limit(10)
        _ = await ctx.send(_board("Everywhere", rows))

    # Blocklist: stored once, cached everywhere, refreshed over the mesh

    @is_owner()
    @hybrid_command(description="Stop a user earning XP on every cluster")
    async def block(self, ctx: Context[MeshBot], user: User, *, reason: str = "") -> None:
        _ = await self.bot.db.blocked.upsert(Blocked(user_id=user.id, reason=reason, by=ctx.author.id))
        missed = await self.bot.cluster.publish("blocklist-changed")
        _ = await ctx.send(f"Blocked {user.display_name} on every cluster{_missed(missed)}")

    @is_owner()
    @hybrid_command(description="Let a user earn XP again")
    async def unblock(self, ctx: Context[MeshBot], user: User) -> None:
        removed = await self.bot.db.blocked.delete(user.id)
        missed = await self.bot.cluster.publish("blocklist-changed")
        state = "Unblocked" if removed else "Was not blocked:"
        _ = await ctx.send(f"{state} {user.display_name}{_missed(missed)}")

    # Mesh

    @hybrid_command(description="Stats from every cluster, on every cloud")
    async def clusters(self, ctx: Context[MeshBot]) -> None:
        replies = await self.bot.cluster.broadcast("stats", type=ClusterStats, within=5)
        fields: list[EmbedField] = []
        guilds = writes = 0
        for cluster, reply in sorted(replies.items()):
            if isinstance(reply, ClusterRequestError):
                fields.append(EmbedField(name=f"Cluster {cluster}", value=f"unreachable: {reply.text}"))
                continue
            guilds += reply.guilds
            writes += reply.xp_writes
            latency = f"{reply.latency_ms:.0f} ms" if reply.latency_ms is not None else "n/a"
            value = (
                f"{reply.region} ({reply.host})\nshards {reply.shards}\n"
                f"{reply.guilds} guilds, gateway {latency}\n{reply.xp_writes} XP writes"
            )
            fields.append(EmbedField(name=f"Cluster {cluster}", value=value, inline=True))
        title = f"{len(replies)} clusters, {guilds} guilds, {writes} XP writes, database: {self.bot.db.backend}"
        _ = await ctx.send(embed=Embed(title=title, fields=fields))

    @hybrid_command(description="Round-trip time to every cluster over the mesh")
    async def meshping(self, ctx: Context[MeshBot]) -> None:
        lines: list[str] = []
        for cluster in self.bot.cluster.clusters:
            started = time.perf_counter()
            try:
                region = await self.bot.cluster.request(cluster, "region", type=str, within=5)
            except ClusterRequestError as e:
                lines.append(f"cluster {cluster}: {e.text}")
                continue
            elapsed = (time.perf_counter() - started) * 1000
            lines.append(f"cluster {cluster} ({region}): {elapsed:.1f} ms")
        _ = await ctx.send(f"From cluster {self.bot.cluster.id} ({REGION}):\n" + "\n".join(lines))

    @hybrid_command(description="Which cluster and cloud holds a guild")
    async def whereis(self, ctx: Context[MeshBot], guild_id: int) -> None:
        try:
            where = await self.bot.cluster.request_guild(guild_id, "guild", guild_id, type=GuildLocation)
        except ClusterRequestError as e:
            _ = await ctx.send(f"Could not ask cluster {e.cluster}: {e.text}")
            return
        name = where.name or "a guild I'm not in"
        _ = await ctx.send(f"{name} lives on cluster {where.cluster} in {where.region} ({where.members} members)")


def _board(title: str, rows: list[MemberXp]) -> str:
    if not rows:
        return f"{title}: nobody has XP yet"
    lines = [f"{i}. <@{r.user_id}>: {r.xp} XP" for i, r in enumerate(rows, 1)]
    return f"**{title}**\n" + "\n".join(lines)


def _missed(clusters: list[int]) -> str:
    return f" (clusters {clusters} were unreachable and pick it up when they next start)" if clusters else ""


class MeshBot(Bot):
    db: Db
    blocked: frozenset[int]
    last_award: dict[tuple[int, int], float]
    xp_writes: int

    def __init__(self, token: str) -> None:
        super().__init__(token, intents=Intents.default() | Intents.MESSAGE_CONTENT, prefix="!")
        self.db = Db(DATABASE_URL)
        self.blocked = frozenset()
        self.last_award = {}
        self.xp_writes = 0

    async def reload_blocklist(self) -> None:
        self.blocked = frozenset(b.user_id for b in await self.db.blocked.all())

    @override
    async def setup_hook(self) -> None:
        # The supervisor boots clusters one at a time, so only the first creates the tables.
        _ = await self.db.connect(push=True)
        await self.reload_blocklist()
        log.info("cluster %d on %s using %s", self.cluster.id, REGION, self.db.backend)
        mesh = self.cluster

        @mesh.handler("blocklist-changed")
        async def blocklist_changed(message: ClusterMessage) -> None:
            await self.reload_blocklist()
            log.info("blocklist reloaded (%d users) after a change on cluster %d", len(self.blocked), message.source)

        @mesh.handler("region")
        async def region(message: ClusterMessage) -> str:
            del message
            return REGION

        @mesh.handler("stats")
        async def stats(message: ClusterMessage) -> ClusterStats:
            del message
            ids = self.cache.guild_ids()
            guilds = [g for g in map(self.cache.guild, ids) if g is not None]
            latencies = [s.latency for s in self.shards.shards() if s.latency is not None]
            return ClusterStats(
                cluster=mesh.id,
                region=REGION,
                host=platform.node(),
                shards=self.shard_ids,
                guilds=len(ids),
                members=sum(g.member_count for g in guilds),
                latency_ms=sum(latencies) / len(latencies) * 1000 if latencies else None,
                xp_writes=self.xp_writes,
            )

        @mesh.handler("guild")
        async def guild(message: ClusterMessage) -> GuildLocation:
            cached = self.cache.guild(message.decode(int))
            return GuildLocation(
                cluster=mesh.id,
                region=REGION,
                name=cached.name if cached is not None else None,
                members=cached.member_count if cached is not None else 0,
            )

        await self.add_cog(MeshCog(self))

    @override
    async def close(self, *, keep_sessions: bool | None = None) -> None:
        try:
            await super().close(keep_sessions=keep_sessions)
        finally:
            await self.db.close()


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    MeshBot(os.environ["DISCORD_TOKEN"]).run()


if __name__ == "__main__":
    main()
