"""Queries, writes, relations and transactions from docs/database.md.

tests/test_docs_snippets.py runs every function here against memory://.
"""

# Thresholds are written inline so the examples read like the ones on the page.
# ruff: noqa: PLR2004

from __future__ import annotations

from typing import final

from luna.database import (
    Database,
    Model,
    PrimaryKey,
    Table,
    belongs_to,
    contains,
    desc,
    has_many,
    has_one,
    is_in,
    is_none,
    not_,
    related,
)


# [docs:relations]
class Guild(Model):
    id: PrimaryKey[int]
    members: list[Member] = has_many("guild_id")
    settings: Settings | None = has_one("guild_id")


class Member(Model, primary_key=("guild_id", "user_id")):
    guild_id: int
    user_id: int
    name: str = ""
    xp: int = 0
    nick: str | None = None
    guild: Guild | None = belongs_to("guild_id")
    strikes: list[Strike] = has_many(("guild_id", "user_id"))


# [/docs:relations]


class Settings(Model):
    guild_id: PrimaryKey[int]
    welcome: str | None = None


class Strike(Model, primary_key=("guild_id", "user_id", "n")):
    guild_id: int
    user_id: int
    n: int
    reason: str = ""


@final
class Db(Database):
    guilds = Table(Guild)
    members = Table(Member)


async def reading(db: Db, g: int, ids: list[int]) -> list[list[Member]]:
    # [docs:reading]
    mixed = await db.members.where(Member.guild_id == g, (Member.xp > 100) | (Member.name == "ann"))
    plain = await db.members.where(guild_id=g, name="ann")  # plain equality
    some = await db.members.where(is_in(Member.user_id, ids))
    mods = await db.members.where(contains(Member.name, "mod", ignore_case=True))
    a_names = await db.members.where(Member.name.startswith("a"))
    nicked = await db.members.where(not_(is_none(Member.nick)))
    # [/docs:reading]
    return [mixed, plain, some, mods, a_names, nicked]


async def writing(db: Db, g: int, u: int) -> None:
    # [docs:writing]
    member = await db.members.create(Member(guild_id=g, user_id=u, name="ann"))  # UniqueViolation if taken
    member = await db.members.update((g, u), xp=Member.xp + 10)  # RecordNotFound if missing
    reset = await db.members.where(Member.guild_id == g).update(xp=0)  # returns the count
    member = await db.members.upsert(Member(guild_id=g, user_id=u, name="ann"), xp=Member.xp + 1)
    member.nick = "a"
    member = await db.save(member)  # writes every field
    existed = await db.members.delete((g, u))  # True if it existed
    removed = await db.members.where(Member.xp < 5).delete()
    # [/docs:writing]
    del reset, existed, removed


async def including(db: Db, g: int, u: int) -> tuple[list[Guild], Member | None, list[Guild]]:
    # [docs:include]
    guilds = await db.guilds.include(Guild.settings, Guild.members)
    member = await db.members.where(guild_id=g, user_id=u).include(Member.guild).first()

    top_five = await db.guilds.include(
        related(Guild.members, Member.xp >= 10, order_by=desc(Member.xp), limit=5, include=[Member.strikes])
    )
    # [/docs:include]
    return guilds, member, top_five


async def transfer(db: Db, g: int, u: int, other: int) -> None:
    # [docs:transaction]
    async with db.transaction() as tx:
        _ = await tx.members.update((g, u), xp=Member.xp - 10)
        _ = await tx.members.update((g, other), xp=Member.xp + 10)
    # [/docs:transaction]
