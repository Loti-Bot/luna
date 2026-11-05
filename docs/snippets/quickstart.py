"""The bot in docs/quickstart.md; tests/test_docs_snippets.py checks it."""

# [docs:bot]
import os
from typing import override

from luna import Bot, Cog, Context, Intents
from luna.commands import hybrid_command


class General(Cog[Bot]):
    @hybrid_command(description="Check that the bot is online")
    async def ping(self, ctx: Context[Bot]) -> None:
        _ = await ctx.send("Pong!")


class MyBot(Bot):
    @override
    async def setup_hook(self) -> None:
        await self.add_cog(General())


def main() -> None:
    MyBot(
        token=os.environ["DISCORD_TOKEN"],
        intents=Intents.default(),
        prefix="!",
    ).run()


if __name__ == "__main__":
    main()
# [/docs:bot]
