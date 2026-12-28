from __future__ import annotations

import json
import threading
import time

import pytest

from luna._native import Cache
from luna.cache import CachePolicy


def big_guild(members: int) -> str:
    return json.dumps(
        {
            "id": "100",
            "name": "Luna",
            "owner_id": "1",
            "member_count": members,
            "channels": [{"id": "200", "type": 0, "name": "general"}],
            "roles": [{"id": "100", "name": "@everyone", "permissions": "3072"}],
            "members": [
                {"user": {"id": str(10_000 + index), "username": f"user{index}"}, "roles": [], "joined_at": None}
                for index in range(members)
            ],
        }
    )


def test_apply_rejects_invalid_json() -> None:
    cache = Cache(CachePolicy().to_native())
    with pytest.raises(ValueError, match="EOF"):
        cache.apply("GUILD_CREATE", '{"id": "100"')
    cache.apply("GUILD_CREATE", '{"id": {"nested": true}}')
    assert cache.guild_ids() == [], "valid JSON of the wrong shape is ignored, as before"


def test_apply_from_a_thread_fills_the_cache() -> None:
    cache = Cache(CachePolicy().to_native())
    worker = threading.Thread(target=cache.apply, args=("GUILD_CREATE", big_guild(500)))
    worker.start()
    worker.join()
    assert len(cache.guild_members(100)) == 500
    assert cache.stats()["users"].len == 500


def test_large_apply_lets_other_threads_run() -> None:
    payload = big_guild(50_000)
    cache = Cache(CachePolicy().to_native())
    started = threading.Event()
    took: list[float] = []

    def apply() -> None:
        started.set()
        start = time.perf_counter()
        cache.apply("GUILD_CREATE", payload)
        took.append(time.perf_counter() - start)

    worker = threading.Thread(target=apply)
    worker.start()
    _ = started.wait()
    worst, last = 0.0, time.perf_counter()
    while worker.is_alive():
        now = time.perf_counter()
        worst, last = max(worst, now - last), now
    worker.join()
    if took[0] < 0.05:
        pytest.skip("apply finished too quickly to tell whether the GIL was released")
    # Holding the GIL would freeze this loop for the whole apply.
    assert worst < took[0] / 2
