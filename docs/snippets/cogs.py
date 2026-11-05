"""Code shown in docs/cogs.md; tests/test_docs_snippets.py checks it."""

from __future__ import annotations

import logging
from typing import override

from luna import Bot, Cog, Context
from luna.commands import hybrid_command, listen
from luna.events import GuildCreate, MessageCreate

log = logging.getLogger(__name__)


# [docs:cog]
class Greetings(Cog[Bot], name="greetings"):
    def __init__(self, bot: Bot) -> None:
        self.bot: Bot = bot
        self.greeted: set[int] = set()

    @override
    async def cog_load(self) -> None:
        # Runs before the cog's commands are reachable; open connections or load state here.
        log.info("greetings loaded")

    @override
    async def cog_unload(self) -> None:
        self.greeted.clear()

    @hybrid_command(description="Say hello once")
    async def hello(self, ctx: Context[Bot]) -> None:
        first = ctx.author.id not in self.greeted
        self.greeted.add(ctx.author.id)
        _ = await ctx.send("Hello!" if first else "Hello again!")

    @listen(MessageCreate)
    async def on_message(self, event: MessageCreate) -> None:
        if event.content == "hello bot":
            _ = await self.bot.rest.add_reaction(event.channel_id, event.id, "\N{WAVING HAND SIGN}")

    @listen(GuildCreate)
    async def on_guild(self, event: GuildCreate) -> None:
        log.info("joined %s on shard %d", event.name, event.shard_id)


# [/docs:cog]


# [docs:bot]
class MyBot(Bot):
    @override
    async def setup_hook(self) -> None:
        # Runs once before the shards connect.
        await self.add_cog(Greetings(self))
        await self.load_extension("cogs.music")


# [/docs:bot]


# [docs:listen]
def add_listeners(bot: Bot) -> None:
    @bot.listen(MessageCreate)
    async def log_messages(event: MessageCreate) -> None:
        log.debug("message %d in %d", event.id, event.channel_id)


# [/docs:listen]
