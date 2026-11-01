from __future__ import annotations

import asyncio

from luna.cluster.autoscale import AutoScalePolicy, AutoScaler, ScaleDecision, decide
from luna.models import GatewayBot, SessionStartLimit


def gateway(shards: int, *, remaining: int = 1000, max_concurrency: int = 1) -> GatewayBot:
    limit = SessionStartLimit(total=1000, remaining=remaining, reset_after=0, max_concurrency=max_concurrency)
    return GatewayBot(url="wss://gateway.discord.gg", shards=shards, session_start_limit=limit)


class FakeSupervisor:
    shard_count: int
    clusters: int
    max_concurrency: int
    succeed: bool
    calls: list[tuple[int, int | None]]

    def __init__(self, shard_count: int, clusters: int, *, succeed: bool = True) -> None:
        self.shard_count = shard_count
        self.clusters = clusters
        self.max_concurrency = 1
        self.succeed = succeed
        self.calls = []

    async def reshard(self, shard_count: int, clusters: int | None = None) -> bool:
        self.calls.append((shard_count, clusters))
        if self.succeed:
            self.shard_count = shard_count
            self.clusters = clusters or self.clusters
        return self.succeed


def test_scales_up_to_the_recommendation() -> None:
    decision = decide(AutoScalePolicy(), 4, 2, gateway(6))
    assert decision is not None
    assert (decision.shard_count, decision.clusters) == (6, 2)


def test_no_change_when_recommendation_matches() -> None:
    assert decide(AutoScalePolicy(), 6, 2, gateway(6)) is None


def test_scale_down_is_opt_in() -> None:
    assert decide(AutoScalePolicy(), 8, 2, gateway(4)) is None
    decision = decide(AutoScalePolicy(scale_down=True), 8, 2, gateway(4))
    assert decision is not None
    assert decision.shard_count == 4


def test_rounds_to_max_concurrency_and_applies_headroom() -> None:
    decision = decide(AutoScalePolicy(headroom=0.25), 16, 1, gateway(20, max_concurrency=16))
    assert decision is not None
    assert decision.shard_count == 32  # ceil(20 * 1.25) = 25, rounded up to 16s


def test_clusters_follow_shards_per_cluster() -> None:
    decision = decide(AutoScalePolicy(shards_per_cluster=8), 16, 2, gateway(40))
    assert decision is not None
    assert (decision.shard_count, decision.clusters) == (40, 5)


def test_bounds_are_respected() -> None:
    assert decide(AutoScalePolicy(max_shards=4), 4, 1, gateway(10)) is None
    decision = decide(AutoScalePolicy(min_shards=3), 1, 1, gateway(1))
    assert decision is not None
    assert decision.shard_count == 3


def test_waits_when_session_starts_would_run_out() -> None:
    assert decide(AutoScalePolicy(identify_reserve=10), 4, 1, gateway(8, remaining=17)) is None
    assert decide(AutoScalePolicy(identify_reserve=10), 4, 1, gateway(8, remaining=18)) is not None


def test_scaler_reshards_then_respects_cooldown() -> None:
    async def main() -> None:
        sup = FakeSupervisor(4, 1)
        recommended = 8

        async def fetch() -> GatewayBot:
            return gateway(recommended)

        scaler = AutoScaler(sup, fetch, AutoScalePolicy(shards_per_cluster=4, cooldown=3600))
        assert await scaler.check() == ScaleDecision(8, 2, "scaling up: Discord recommends 8 shards, running 4")
        assert (sup.shard_count, sup.clusters) == (8, 2)

        recommended = 12
        assert await scaler.check() is None  # cooling down
        assert await scaler.check(force=True) is not None
        assert sup.calls == [(8, 2), (12, 3)]

    asyncio.run(main())


def test_failed_reshard_does_not_start_cooldown() -> None:
    async def main() -> None:
        sup = FakeSupervisor(4, 1, succeed=False)

        async def fetch() -> GatewayBot:
            return gateway(8)

        scaler = AutoScaler(sup, fetch, AutoScalePolicy(cooldown=3600))
        assert await scaler.check() is None
        sup.succeed = True
        assert await scaler.check() is not None
        assert sup.calls == [(8, 1), (8, 1)]

    asyncio.run(main())
