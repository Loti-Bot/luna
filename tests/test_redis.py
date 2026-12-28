from __future__ import annotations

import asyncio
import os
import uuid

import pytest

from luna._native import SessionState
from luna.errors import RedisError
from luna.redis import Redis


def test_an_unreachable_server_raises_redis_error() -> None:
    async def main() -> None:
        with pytest.raises(RedisError):
            _ = await Redis.connect("redis://127.0.0.1:9/0", "luna")

    asyncio.run(main())


def test_values_round_trip_under_their_prefix() -> None:
    url = os.environ.get("LUNA_TEST_REDIS")
    if url is None:
        pytest.skip("set LUNA_TEST_REDIS to run against a real Redis")
    prefix = f"luna-test-{uuid.uuid4().hex}"

    async def main() -> None:
        redis = await Redis.connect(url, prefix)
        other = await Redis.connect(url, f"{prefix}-other")
        await redis.put_bytes("key", b"value")
        assert await redis.get_bytes("key") == b"value"
        assert await other.get_bytes("key") is None, "prefixes keep bots apart"
        await redis.delete_bytes("key")
        assert await redis.get_bytes("key") is None

        await redis.put_bytes("short", b"x", ttl=0.2)
        await asyncio.sleep(1.5)
        assert await redis.get_bytes("short") is None

        await redis.save_sessions([SessionState(0, 2, "s0", "wss://g", 5), SessionState(1, 2, "s1", "wss://g", 6)])
        taken = await redis.take_sessions([1], 2)
        assert [(session.shard_id, session.sequence) for session in taken] == [(1, 6)]
        assert await redis.take_sessions([1], 2) == [], "taken sessions are not handed out twice"

    asyncio.run(main())
