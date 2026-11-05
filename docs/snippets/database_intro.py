"""The opening example of docs/database.md; tests/test_docs_snippets.py runs it on memory://."""

# Thresholds are written inline so the examples read like the ones on the page.
# ruff: noqa: PLR2004

from __future__ import annotations

from typing import final

# [docs:intro]
from luna.database import Database, Model, PrimaryKey, Table, desc


class Guild(Model):
    id: PrimaryKey[int]
    prefix: str = "!"
    xp: int = 0


@final
class Db(Database):
    guilds = Table(Guild)


# [/docs:intro]


async def main(url: str, guild_id: int) -> list[Guild]:
    # [docs:intro-use]
    db = await Db(url).connect(push=True)  # e.g. "sqlite://bot.db"

    guild = await db.guilds.get_or_create(guild_id)
    guild = await db.guilds.update(guild_id, prefix="?", xp=Guild.xp + 5)
    top = await db.guilds.where(Guild.xp >= 100).order_by(desc(Guild.xp)).limit(10)
    # [/docs:intro-use]
    del guild
    await db.close()
    return top
