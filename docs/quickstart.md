# Quickstart

## Install

Luna currently requires Python 3.13 or newer. From a project using `uv`, install Luna with:

```sh
git clone https://github.com/Loti-Bot/luna.git
cd luna
uv sync
```

## Create a bot

```python
import os

from luna import Bot, Cog, Context, Intents
from luna.commands import hybrid_command


class General(Cog[Bot]):
    @hybrid_command(description="Check that the bot is online")
    async def ping(self, ctx: Context[Bot]) -> None:
        await ctx.send("Pong!")


class MyBot(Bot):
    async def setup_hook(self) -> None:
        await self.add_cog(General())


MyBot(
    token=os.environ["DISCORD_TOKEN"],
    intents=Intents.default(),
    prefix="!",
).run()
```

Set the token through an environment variable or secret manager in deployed applications rather than
committing it to source control. Enable the intents required by your bot in the Discord Developer
Portal and in `Intents`.

Hybrid commands can be invoked as prefix and application commands from the same definition. See the
[example bot](https://github.com/Loti-Bot/luna/blob/main/examples/bot.py) for cogs, cache limits,
metrics, snapshots, and event listeners.
