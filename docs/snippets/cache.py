"""Code shown in docs/cache.md; tests/test_docs_snippets.py checks it."""

from __future__ import annotations

import os

from luna import Bot, CachePolicy, Limit

GUILD_ID = 123456789012345678


# [docs:policy]
policy = CachePolicy(
    members=Limit.at_most(50_000, ttl=3600),  # at most 50k, each dropped an hour after its last update
    messages=Limit.off(),
    users=Limit.unbounded(),
    member_guilds=frozenset({GUILD_ID}),  # only cache members of some guilds
    message_content=False,  # keep message metadata, drop text
)
# [/docs:policy]

# [docs:presets]
permissions_only = CachePolicy.minimal()  # guilds, channels and roles: enough for permission checks
nothing = CachePolicy.disabled()
home_members = CachePolicy().only_members_of([GUILD_ID])
# [/docs:presets]


def make_bot() -> Bot:
    # [docs:bot]
    return Bot(os.environ["DISCORD_TOKEN"], cache=policy)
    # [/docs:bot]


def tune(bot: Bot) -> dict[str, int]:
    # [docs:runtime]
    bot.set_cache_policy(CachePolicy.minimal())  # applies now, evicting what no longer fits
    bot.cache.clear("members")
    bot.cache.evict_guild(GUILD_ID)
    dropped = bot.cache.sweep()  # expired entries; also runs every sweep_interval seconds
    sizes = {resource: stats.len for resource, stats in bot.cache.stats().items()}
    # [/docs:runtime]
    del dropped
    return sizes


def lookups(bot: Bot, channel_id: int, user_id: int) -> bool:
    # [docs:reads]
    guild = bot.cache.guild(GUILD_ID)
    member = bot.cache.member(GUILD_ID, user_id)
    permissions = bot.cache.member_permissions(GUILD_ID, user_id, channel_id)  # None if not cached
    # [/docs:reads]
    return guild is not None and member is not None and permissions is not None
