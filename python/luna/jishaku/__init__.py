"""Jishaku for Luna: an owner-only ``jsk`` command group for debugging a running bot.

Turn it on in any of three ways::

    Bot(token, prefix="!", jishaku=True)
    Bot(token, prefix="!", jishaku=JishakuConfig(disabled=frozenset({Feature.SHELL})))
    await bot.load_extension("luna.jishaku")  # reads LUNA_JISHAKU_* environment variables

and off again with ``await bot.disable_jishaku()`` or ``unload_extension``. Feature groups
switch on and off at runtime with ``jsk enable <feature>`` and ``jsk disable <feature>``.
"""

from __future__ import annotations

from typing import Protocol

from luna.jishaku.cog import Jishaku, JishakuBot
from luna.jishaku.config import Feature, JishakuConfig

__all__ = ("Feature", "Jishaku", "JishakuBot", "JishakuConfig", "setup", "teardown")


class _Host(Protocol):
    async def enable_jishaku(self, config: JishakuConfig | None = None) -> None: ...

    async def disable_jishaku(self) -> None: ...


async def setup(bot: _Host) -> None:
    await bot.enable_jishaku()


async def teardown(bot: _Host) -> None:
    await bot.disable_jishaku()
