"""Code shown in docs/jishaku.md; tests/test_docs_snippets.py checks it."""

from __future__ import annotations

import os

from luna import Bot
from luna.jishaku import Feature, JishakuConfig


def make_bots() -> tuple[Bot, Bot]:
    token = os.environ["DISCORD_TOKEN"]
    # [docs:config]
    bot = Bot(token, prefix="!", jishaku=True)

    custom = Bot(
        token,
        prefix="!",
        jishaku=JishakuConfig(
            name="dev",
            aliases=(),
            disabled=frozenset({Feature.SHELL}),
        ),
    )
    # [/docs:config]
    return bot, custom


async def toggle(bot: Bot) -> bool:
    # [docs:runtime]
    await bot.enable_jishaku()  # or enable_jishaku(JishakuConfig(...)) to reconfigure
    await bot.disable_jishaku()
    loaded = bot.jishaku  # the loaded cog, or None
    # [/docs:runtime]
    return loaded is None
