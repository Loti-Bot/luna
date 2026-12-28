from __future__ import annotations

import json

import pytest

from luna.cache import Cache, CachePolicy, Limit


def guild(guild_id: int, *, member_ids: tuple[int, ...] = (2,)) -> str:
    return json.dumps(
        {
            "id": str(guild_id),
            "name": f"g{guild_id}",
            "owner_id": "1",
            "member_count": len(member_ids),
            "channels": [{"id": str(guild_id * 10), "type": 0, "name": "general"}],
            "roles": [{"id": str(guild_id), "name": "@everyone", "permissions": "3072"}],
            "emojis": [{"id": str(guild_id * 100), "name": "wave"}],
            "members": [
                {"user": {"id": str(member_id), "username": f"u{member_id}"}, "roles": []} for member_id in member_ids
            ],
        }
    )


def message(message_id: int, *, channel_id: int = 9, author_id: int = 5, content: str = "hello") -> str:
    return json.dumps(
        {
            "id": str(message_id),
            "channel_id": str(channel_id),
            "author": {"id": str(author_id), "username": "author"},
            "content": content,
        }
    )


def test_limit_constructors() -> None:
    assert Limit.off() == Limit(enabled=False)
    assert Limit.unbounded() == Limit()
    assert Limit.at_most(10, ttl=5.0) == Limit(max_entries=10, ttl=5.0)


def test_zero_entries_is_rejected_in_favour_of_turning_the_resource_off() -> None:
    with pytest.raises(ValueError, match="disable the resource"):
        _ = Limit.at_most(0).to_native()


def test_default_policy_caches_everything_from_a_guild() -> None:
    cache = Cache(CachePolicy().to_native())
    cache.apply("GUILD_CREATE", guild(100))
    assert cache.guild_ids() == [100]
    assert [channel.id for channel in cache.guild_channels(100)] == [1000]
    assert [role.id for role in cache.guild_roles(100)] == [100]
    assert [emoji.id for emoji in cache.guild_emojis(100)] == [10000]
    member = cache.member(100, 2)
    assert member is not None
    assert member.user_id == 2
    user = cache.user(2)
    assert user is not None
    assert user.username == "u2"


def test_minimal_policy_keeps_only_what_permission_checks_need() -> None:
    cache = Cache(CachePolicy.minimal().to_native())
    cache.apply("GUILD_CREATE", guild(100))
    cache.apply("MESSAGE_CREATE", message(1, channel_id=1000))
    assert cache.guild(100) is not None
    assert cache.channel(1000) is not None
    assert cache.member_permissions(100, 1, 1000) is not None, "the owner's permissions resolve without members"
    assert cache.guild_emojis(100) == []
    assert cache.member(100, 2) is None
    assert cache.user(2) is None
    assert cache.message(1) is None


def test_disabled_policy_caches_nothing() -> None:
    cache = Cache(CachePolicy.disabled().to_native())
    cache.apply("GUILD_CREATE", guild(100))
    cache.apply("MESSAGE_CREATE", message(1))
    assert cache.guild(100) is None
    assert cache.channel(1000) is None
    assert cache.message(1) is None
    assert all(entry_stats.len == 0 for entry_stats in cache.stats().values())


def test_only_members_of_restricts_member_caching_to_those_guilds() -> None:
    policy = CachePolicy().only_members_of([100])
    assert policy.member_guilds == frozenset({100})
    cache = Cache(policy.to_native())
    cache.apply("GUILD_CREATE", guild(100, member_ids=(2,)))
    cache.apply("GUILD_CREATE", guild(101, member_ids=(3,)))
    assert cache.member(100, 2) is not None
    assert cache.member(101, 3) is None
    assert cache.guild(101) is not None


def test_message_content_can_be_left_out_of_the_cache() -> None:
    cache = Cache(CachePolicy(message_content=False).to_native())
    cache.apply("MESSAGE_CREATE", message(1, content="secret"))
    cached = cache.message(1)
    assert cached is not None
    assert cached.content == ""


def test_messages_per_channel_keeps_the_newest() -> None:
    cache = Cache(CachePolicy(messages_per_channel=2).to_native())
    for message_id in range(1, 5):
        cache.apply("MESSAGE_CREATE", message(message_id))
    cache.apply("MESSAGE_CREATE", message(10, channel_id=8))
    assert [cache.message(message_id) is not None for message_id in range(1, 5)] == [False, False, True, True]
    assert cache.message(10) is not None, "the cap applies per channel"


def test_max_entries_bounds_a_resource() -> None:
    cache = Cache(CachePolicy(users=Limit.at_most(3)).to_native())
    for user_id in range(1, 11):
        cache.apply("MESSAGE_CREATE", message(user_id, author_id=user_id))
    users = cache.stats()["users"]
    assert users.len <= 3
    # Recency has one-second resolution, so which of these tied entries go is arbitrary.
    assert users.evictions >= 7


def test_clearing_by_resource_and_entirely() -> None:
    cache = Cache(CachePolicy().to_native())
    cache.apply("GUILD_CREATE", guild(100))
    cache.apply("MESSAGE_CREATE", message(1))
    cache.clear("messages")
    assert cache.message(1) is None
    assert cache.guild(100) is not None
    with pytest.raises(ValueError, match="unknown cache resource"):
        cache.clear("guild")
    cache.clear_all()
    assert all(entry_stats.len == 0 for entry_stats in cache.stats().values())


def test_swapping_in_a_stricter_policy_evicts_what_it_no_longer_allows() -> None:
    cache = Cache(CachePolicy().to_native())
    cache.apply("GUILD_CREATE", guild(100))
    cache.apply("MESSAGE_CREATE", message(1))
    cache.set_policy(CachePolicy.minimal().to_native())
    assert cache.message(1) is None
    assert cache.member(100, 2) is None
    assert cache.guild(100) is not None
