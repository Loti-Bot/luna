"""Code shown in docs/dev-mode.md; tests/test_docs_snippets.py checks it."""

from __future__ import annotations

from typing import override

from luna import Bot
from luna.dev import enable_dev_mode


# [docs:enable]
class MyBot(Bot):
    @override
    async def setup_hook(self) -> None:
        await self.load_extension("mybot.cogs.music")
        await self.load_extension("mybot.cogs.admin")
        _ = enable_dev_mode(self, guild_id=123456789012345678)


# [/docs:enable]
