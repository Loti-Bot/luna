from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass, field
from pathlib import Path
from typing import Literal

import msgspec
from msgspec import UNSET, UnsetType

__all__ = ("Activity", "Presence", "RestConfig", "ShardConfig", "SnapshotConfig", "WatchdogConfig")


@dataclass(frozen=True, slots=True)
class ShardConfig:
    count: int | None = None
    """Total shards. ``None`` uses Discord's recommendation from ``GET /gateway/bot``."""
    ids: Sequence[int] | None = None
    """Shards run by this process. ``None`` runs all of them."""
    compress: bool = True
    compression: Literal["zlib-stream", "zstd-stream"] = "zlib-stream"
    large_threshold: int = 250
    identify_reserve: int = 10
    """Session starts kept back. Running out of them makes Discord reset the token."""
    event_buffer: int = 8192
    max_message_size: int = 128 * 1024 * 1024


@dataclass(frozen=True, slots=True)
class RestConfig:
    base_url: str | None = None
    global_per_second: int = 50
    """Discord's global limit for the whole token. ``LUNA_GLOBAL_PER_SECOND`` overrides it."""
    shared_budget: bool = True
    """Clusters share the global limit by demand instead of splitting it evenly."""
    invalid_warn_ratio: float = 0.5
    invalid_halt_ratio: float = 0.9
    """Requests stop at this fraction of Discord's 10,000 invalid requests per 10 minutes."""
    max_retries: int = 3
    timeout: float = 30.0


@dataclass(frozen=True, slots=True)
class SnapshotConfig:
    """Where the cache (and, on clean shutdown, the gateway sessions) are persisted.

    Periodic snapshots contain only the cache. Sessions are written only by a clean shutdown
    or handoff, when their sequence numbers are exact; resuming from an older sequence would
    replay events the previous process already handled, and commands would run twice.

    ``key`` signs snapshots with HMAC-SHA256 and makes the bot ignore any snapshot that is
    unsigned or signed with another key. Without it, whoever can write the snapshot file or
    Redis key decides what the cache starts with. Use at least 32 random bytes, kept out of
    the code (``os.environ["LUNA_SNAPSHOT_KEY"].encode()``); every worker needs the same one.
    """

    path: Path | None = None
    redis_key: str | None = None
    interval: float | None = 300.0
    max_session_age: float = 120.0
    max_bytes: int = 4 * 1024 * 1024 * 1024
    key: bytes | None = field(default=None, repr=False)


@dataclass(frozen=True, slots=True)
class WatchdogConfig:
    threshold: float = 0.25
    interval: float = 0.05
    ignore_paths: tuple[str, ...] = field(default_factory=tuple[str, ...])


class Activity(msgspec.Struct, omit_defaults=True):
    name: str
    type: int = 0
    state: str | UnsetType = UNSET
    url: str | UnsetType = UNSET


class Presence(msgspec.Struct, omit_defaults=False):
    status: Literal["online", "idle", "dnd", "invisible"] = "online"
    activities: list[Activity] = msgspec.field(default_factory=list[Activity])
    afk: bool = False
    since: int | None = None

    def to_json(self) -> str:
        return msgspec.json.encode(self).decode()
