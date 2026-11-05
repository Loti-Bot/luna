"""An extension module as shown in docs/cogs.md (``cogs/music.py`` there)."""

from __future__ import annotations

from luna import Bot, Cog, Context
from luna.commands import hybrid_command


# [docs:extension]
class Music(Cog[Bot]):
    @hybrid_command(description="What is playing")
    async def playing(self, ctx: Context[Bot]) -> None:
        _ = await ctx.send("Nothing yet.")


async def setup(bot: Bot) -> None:
    await bot.add_cog(Music())


async def teardown(bot: Bot) -> None:
    # Optional. Cogs defined in this module are removed before it runs.
    del bot


# [/docs:extension]
