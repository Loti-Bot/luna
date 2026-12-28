"""Reshards a supervised bot as Discord's recommended shard count changes.

Discord recommends about one shard per 1,000 guilds and closes a shard past 2,500 with 4011.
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
    shard_count: int
    clusters: int
    max_concurrency: int

    async def reshard(self, shard_count: int, clusters: int | None = None) -> bool: ...


@dataclass(frozen=True, slots=True)
class AutoScalePolicy:
    interval: float = 1800.0
    """Seconds between checks of ``GET /gateway/bot``."""
    shards_per_cluster: int | None = None
    """``None`` keeps the current cluster count."""
    headroom: float = 0.0
    """Fraction to run above Discord's recommendation when resharding, e.g. ``0.25`` for 25%
    spare shards. The next reshard up waits until the recommendation outgrows that spare room."""
    min_shards: int = 1
    max_shards: int | None = None
    scale_down: bool = False
    """Shrinking costs a full re-identify for little gain, so it is opt-in."""
    scale_down_margin: float = 0.25
    """Shrink only when the new count is at least this fraction below the current one."""
    confirm_down: int = 3
    """Consecutive checks that must all call for shrinking, since a recommendation that wobbles
    around a boundary would otherwise cost a full re-identify each time."""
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
    needed = _round_up(max(gateway.shards, policy.min_shards, 1), concurrency)
    target = _round_up(max(wanted, policy.min_shards, 1), concurrency)
    if policy.max_shards is not None:
        needed = min(needed, policy.max_shards)
        target = min(target, policy.max_shards)

    grow = needed > shard_count
    shrink = (
        policy.scale_down
        and target < shard_count
        and target <= shard_count * (1 - max(0.0, min(policy.scale_down_margin, 1.0)))
    )
    if not (grow or shrink):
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
    _down_votes: int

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
        self._down_votes = 0

    async def check(self, *, force: bool = False) -> ScaleDecision | None:
        """Fetches the recommendation and reshards if needed; ``force`` ignores the cooldown
        and ``confirm_down``. Returns the decision that was carried out, or ``None``."""
        last_scaled = self._last_scaled
        if not force and last_scaled is not None and time.monotonic() - last_scaled < self.policy.cooldown:
            return None

        gateway = await self._fetch()
        supervisor = self.supervisor
        supervisor.max_concurrency = gateway.session_start_limit.max_concurrency

        decision = decide(self.policy, supervisor.shard_count, supervisor.clusters, gateway)
        if decision is None:
            self._down_votes = 0
            return None

        shrinking = decision.shard_count <= supervisor.shard_count
        self._down_votes = self._down_votes + 1 if shrinking else 0
        if shrinking and not force and self._down_votes < self.policy.confirm_down:
            _log.info(
                "autoscale would shrink to %d shards; waiting for %d more checks to agree",
                decision.shard_count,
                self.policy.confirm_down - self._down_votes,
            )
            return None

        _log.info(
            "%s; resharding to %d shards in %d clusters", decision.reason, decision.shard_count, decision.clusters
        )
        if not await supervisor.reshard(decision.shard_count, decision.clusters):
            return None

        self._down_votes = 0
        self._last_scaled = time.monotonic()
        return decision

    async def run(self) -> None:
        while True:
            await asyncio.sleep(self.policy.interval)
            try:
                _ = await self.check()
            except Exception:  # noqa: BLE001 - one failed lookup must not end autoscaling
                _log.exception("autoscale check failed")
