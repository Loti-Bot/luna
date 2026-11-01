from __future__ import annotations

import pytest

from luna._native import Cache, SnapshotError, decode_snapshot, encode_snapshot
from luna.cache import CachePolicy

KEY = b"k" * 32


def _cache() -> Cache:
    return Cache(CachePolicy().to_native())


def test_signed_snapshot_needs_the_same_key() -> None:
    data = encode_snapshot(_cache(), [], 1, key=KEY)
    assert decode_snapshot(data, _cache(), key=KEY).shard_count == 1
    with pytest.raises(SnapshotError, match="signature"):
        _ = decode_snapshot(data, _cache(), key=b"x" * 32)


def test_a_configured_key_refuses_unsigned_snapshots() -> None:
    unsigned = encode_snapshot(_cache(), [], 1)
    with pytest.raises(SnapshotError, match="not signed"):
        _ = decode_snapshot(unsigned, _cache(), key=KEY)


def test_short_keys_are_rejected() -> None:
    with pytest.raises(ValueError, match="32 bytes"):
        _ = encode_snapshot(_cache(), [], 1, key=b"short")
