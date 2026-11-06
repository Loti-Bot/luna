"""Code shown in docs/testing.md as the bot under test; tests/test_docs_snippets.py runs it."""

from __future__ import annotations

from typing import override

from luna import Bot
from luna.commands import Choice, Cog, Context, command, hybrid_command, is_owner
from luna.runtime.config import RestConfig

# [docs:shop]
FRUIT = ["apple", "apricot", "banana"]


class Store(Cog["Shop"]):
    @hybrid_command(description="Buy some fruit")
    async def buy(self, ctx: Context[Shop], item: str, amount: int = 1) -> None:
        _ = await ctx.send(f"{amount} x {item}", ephemeral=True)

    @buy.autocomplete("item")
    async def _fruit(self, ctx: Context[Shop], current: str) -> list[Choice]:
        del ctx
        return [Choice(f, f) for f in FRUIT if f.startswith(current)]

    @is_owner()
    @command()
    async def shutdown(self, ctx: Context[Shop]) -> None:
        _ = await ctx.send("bye")


class Shop(Bot):
    def __init__(self, token: str, *, rest: RestConfig | None = None) -> None:
        super().__init__(token, prefix="!", rest=rest)

    @override
    async def setup_hook(self) -> None:
        await self.add_cog(Store())


# [/docs:shop]
