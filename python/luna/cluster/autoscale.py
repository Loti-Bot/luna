"""Grows (and optionally shrinks) a supervised bot's shard and cluster count on its own.

Discord recommends a shard count in ``GET /gateway/bot`` (roughly one shard per 1,000 guilds)
and closes a shard with 4011 once it passes 2,500. The scaler polls that endpoint and, when the
recommendation moves past the current count, runs :meth:`Supervisor.reshard`, which brings up
the new generation alongside the old one before switching delivery over, so scaling has the
same no-gap guarantee as a manual ``reshard``.

A reshard identifies every shard again, so it is skipped while the daily session-start budget
could not cover it with ``identify_reserve`` left over; the next check tries again.
"""

from __future__ import annotations

import asyncio
import logging
import math
import time
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from typing import Protocol

from luna.models import GatewayBot

__all__ = ("AutoScalePolicy", "AutoScaler", "Scalable", "ScaleDecision", "decide")

_log = logging.getLogger("luna.cluster")


class Scalable(Protocol):
    """What the scaler needs from :class:`luna.cluster.Supervisor`."""

    shard_count: int
    clusters: int
    max_concurrency: int

    async def reshard(self, shard_count: int, clusters: int | None = None) -> bool: ...


@dataclass(frozen=True, slots=True)
class AutoScalePolicy:
    interval: float = 1800.0
    """Seconds between checks of ``GET /gateway/bot``."""
    shards_per_cluster: int | None = None
    """Cluster count becomes ``ceil(shards / shards_per_cluster)``; ``None`` keeps the current count."""
    headroom: float = 0.0
    """Fraction to run above Discord's recommendation, e.g. ``0.25`` for 25% spare shards."""
    min_shards: int = 1
    max_shards: int | None = None
    scale_down: bool = False
    """Shrinking costs a full re-identify for little gain, so it is opt-in."""
    cooldown: float = 3600.0
    """Minimum seconds between two scaling reshards."""
    identify_reserve: int = 10
    """Session starts that must remain after a reshard; matches ``Config.identify_reserve``."""


@dataclass(frozen=True, slots=True)
class ScaleDecision:
    shard_count: int
    clusters: int
    reason: str


def _round_up(value: int, multiple: int) -> int:
    multiple = max(multiple, 1)
    return -(-value // multiple) * multiple


def decide(policy: AutoScalePolicy, shard_count: int, clusters: int, gateway: GatewayBot) -> ScaleDecision | None:
    """The reshard to run for ``gateway``'s recommendation, or ``None`` to stay put."""
    concurrency = gateway.session_start_limit.max_concurrency
    wanted = math.ceil(gateway.shards * (1 + policy.headroom))
    # Large bot sharding requires a multiple of max_concurrency; elsewhere it keeps identify buckets whole.
    target = _round_up(max(wanted, policy.min_shards, 1), concurrency)
    if policy.max_shards is not None:
        target = min(target, policy.max_shards)
    if target == shard_count or (target < shard_count and not policy.scale_down):
        return None
    if gateway.session_start_limit.remaining - target < policy.identify_reserve:
        _log.warning(
            "autoscale wants %d shards but only %d session starts remain; waiting for the daily reset",
            target,
            gateway.session_start_limit.remaining,
        )
        return None
    new_clusters = clusters if policy.shards_per_cluster is None else math.ceil(target / policy.shards_per_cluster)
    direction = "up" if target > shard_count else "down"
    reason = f"scaling {direction}: Discord recommends {gateway.shards} shards, running {shard_count}"
    return ScaleDecision(target, max(1, min(new_clusters, target)), reason)


class AutoScaler:
    supervisor: Scalable
    policy: AutoScalePolicy
    _fetch: Callable[[], Awaitable[GatewayBot]]
    _last_scaled: float | None

    def __init__(
        self,
        supervisor: Scalable,
        fetch: Callable[[], Awaitable[GatewayBot]],
        policy: AutoScalePolicy | None = None,
    ) -> None:
        self.supervisor = supervisor
        self.policy = policy or AutoScalePolicy()
        self._fetch = fetch
        self._last_scaled = None

    async def check(self, *, force: bool = False) -> ScaleDecision | None:
        """Fetches the recommendation and reshards if needed; ``force`` ignores the cooldown.
        Returns the decision that was carried out, or ``None``."""
        last = self._last_scaled
        if not force and last is not None and time.monotonic() - last < self.policy.cooldown:
            return None
        gateway = await self._fetch()
        sup = self.supervisor
        sup.max_concurrency = gateway.session_start_limit.max_concurrency
        decision = decide(self.policy, sup.shard_count, sup.clusters, gateway)
        if decision is None:
            return None
        _log.info(
            "%s; resharding to %d shards in %d clusters", decision.reason, decision.shard_count, decision.clusters
        )
        if not await sup.reshard(decision.shard_count, decision.clusters):
            return None
        self._last_scaled = time.monotonic()
        return decision

    async def run(self) -> None:
        """Checks every ``policy.interval`` seconds until cancelled. A failed check is logged and retried."""
        while True:
            await asyncio.sleep(self.policy.interval)
            try:
                _ = await self.check()
            except Exception:  # noqa: BLE001 - one failed lookup must not end autoscaling
                _log.exception("autoscale check failed")
