"""Code shown in docs/tasks.md; tests/test_docs_snippets.py checks it."""

from __future__ import annotations

import logging
import os
from datetime import time, timedelta
from uuid import uuid4

import msgspec

from luna import Bot, Cog, Context
from luna.commands import hybrid_command
from luna.models import PartialChannel
from luna.tasks import FileStore, Job, RedisStore, job, loop

log = logging.getLogger(__name__)


# [docs:loops]
class Reports(Cog[Bot]):
    def __init__(self) -> None:
        self.refreshes: int = 0

    @loop(minutes=10)
    async def refresh(self) -> None:
        self.refreshes += 1

    @loop(time=time(9, 0), shard=0)  # daily at 09:00 UTC, in one process only
    async def daily(self) -> None:
        log.info("daily report")

    @loop(seconds=30, count=10, now=False)  # waits 30s first, stops after 10 runs
    async def warmup(self) -> None: ...

    @hybrid_command(description="Loop status")
    async def status(self, ctx: Context[Bot]) -> None:
        _ = await ctx.send(f"refresh ran {self.refresh.runs} times, running: {self.refresh.is_running}")


# [/docs:loops]


# [docs:bot-loop]
def add_heartbeat(bot: Bot) -> None:
    @bot.loop(minutes=1)
    async def heartbeat() -> None:
        log.info("%d guilds cached", len(bot.cache.guild_ids()))


# [/docs:bot-loop]


# [docs:jobs]
class Reminder(msgspec.Struct):
    channel_id: int
    user_id: int
    text: str


class Reminders(Cog[Bot]):
    @job(retries=3, max_lateness=timedelta(days=1))
    async def deliver(self, reminder: Reminder, job: Job[Reminder]) -> None:
        late = f" (sorry, {job.lateness.seconds // 60} min late)" if job.lateness > timedelta(minutes=1) else ""
        _ = await PartialChannel(id=reminder.channel_id).send(f"<@{reminder.user_id}> {reminder.text}{late}")

    @hybrid_command(description="Remind you about something")
    async def remind(self, ctx: Context[Bot], minutes: int, text: str) -> None:
        reminder = Reminder(ctx.channel_id, ctx.author.id, text)
        scheduled = await self.deliver.schedule(
            reminder,
            after=timedelta(minutes=minutes),
            key=f"{ctx.author.id}:{uuid4()}",  # findable per user, see below
            guild_id=ctx.guild_id,  # runs in the process that owns the guild
        )
        _ = await ctx.send(f"I'll remind you <t:{int(scheduled.run_at.timestamp())}:R>.", ephemeral=True)

    @hybrid_command(description="List your reminders")
    async def reminders(self, ctx: Context[Bot]) -> None:
        mine = await self.deliver.pending(prefix=f"{ctx.author.id}:")
        lines = [f"<t:{int(j.run_at.timestamp())}:R> {j.data.text}" for j in mine]
        _ = await ctx.send("\n".join(lines) or "Nothing pending.", ephemeral=True)


# [/docs:jobs]


# [docs:stores]
def make_bot() -> Bot:
    token = os.environ["DISCORD_TOKEN"]
    if redis_url := os.environ.get("REDIS_URL"):
        # One key per shard on the bot's own Redis connection.
        return Bot(token, redis_url=redis_url, job_store=RedisStore())
    # One JSON file per shard; survives restarts on this host.
    return Bot(token, job_store=FileStore("data/jobs"))


# [/docs:stores]
