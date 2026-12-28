from __future__ import annotations

import asyncio
from collections.abc import Mapping
from typing import override

from luna._native import RestClient
from luna.cluster.budget import Report, RestBudget, allocate
from luna.cluster.mesh import ClusterClient
from luna.errors import ClusterRequestError
from luna.rest import HTTPClient, Route
from tests.fakes import FakeDiscord

OK = b'{"ok": true}'


def test_quiet_clusters_lend_their_budget_to_a_busy_one() -> None:
    shares = allocate(50, range(7), {0: 1.0, 1: 1.0, 2: 30.0, 3: 0.5, 4: 1.0, 5: 0.0, 6: 2.0})
    assert sum(shares.values()) <= 50
    assert shares[2] >= 2 * 7, shares
    assert all(shares[cluster] >= 4 for cluster in shares), "a quiet cluster keeps room for a burst"


def test_spare_budget_is_spread_so_nothing_is_stranded() -> None:
    shares = allocate(50, range(5), dict.fromkeys(range(5), 0.0))
    assert sum(shares.values()) == 50
    assert max(shares.values()) - min(shares.values()) <= 1


def test_when_demand_exceeds_the_limit_small_asks_are_met_and_large_ones_share() -> None:
    shares = allocate(50, range(3), {0: 2.0, 1: 100.0, 2: 100.0})
    assert sum(shares.values()) == 50
    assert shares[0] == 7, "2/s with headroom is met in full"
    assert abs(shares[1] - shares[2]) <= 1


def test_clusters_without_reports_keep_the_even_split() -> None:
    shares = allocate(49, range(7), {0: 40.0, 1: 0.0})
    for old in range(2, 7):
        assert shares[old] == 7
    assert shares[0] + shares[1] <= 49 - 5 * 7
    assert shares[0] > shares[1] >= 1


def test_every_cluster_gets_at_least_one_request_a_second() -> None:
    shares = allocate(3, range(5), dict.fromkeys(range(5), 50.0))
    assert all(share >= 1 for share in shares.values())


class _Clusters(ClusterClient):
    """Every cluster in ``ids`` is reachable; a ``None`` reply is a cluster without the handler."""

    _ids: list[int]
    replies: dict[int, float | None]

    def __init__(self, cluster_id: int, ids: list[int], replies: dict[int, float | None]) -> None:
        super().__init__(lambda: ([], 0), cluster_id=cluster_id)
        self._ids = ids
        self.replies = replies

    @property
    @override
    def clusters(self) -> list[int]:
        return self._ids

    @override
    async def broadcast(
        self, topic: str, payload: object = None, **_: object
    ) -> Mapping[int, Report | ClusterRequestError]:
        del topic, payload
        return {
            cluster: Report(demand)
            if demand is not None
            else ClusterRequestError(cluster, "no handler for 'luna:rest-budget'")
            for cluster, demand in self.replies.items()
        }


def test_a_busy_cluster_raises_its_own_share_after_a_round() -> None:
    async def main() -> None:
        async with FakeDiscord(lambda _method, _path: (200, {}, OK)) as fake:
            native = RestClient("t", base_url=fake.base_url, global_per_second=7)
            http = HTTPClient(native)
            # Cluster 6 still runs an older release and answers with an error.
            clusters = _Clusters(2, list(range(7)), {0: 0.0, 1: 0.0, 3: 0.0, 4: 0.0, 5: 0.0, 6: None})
            budget = RestBudget(clusters, native, 49)
            _ = budget.measure()
            _ = await asyncio.gather(
                *(http.raw(Route.of("GET", "/channels/{channel_id}", channel_id=channel_id)) for channel_id in range(7))
            )
            await asyncio.sleep(0.1)
            await budget.exchange()
            assert budget.share > 7
            assert native.stats().global_per_second == budget.share
            assert budget.share <= 49 - 7 - 5 * 4, "the old cluster keeps 7 and each quiet one keeps 4"

    asyncio.run(main())


def test_no_share_changes_until_the_peer_table_arrives() -> None:
    native = RestClient("t", global_per_second=7)
    budget = RestBudget(_Clusters(0, [0], {}), native, 49)
    assert budget.rebalance() == 7
    assert native.stats().global_per_second == 7


def test_shares_move_once_peers_are_known_whatever_the_spawn_count_said() -> None:
    # During a rolling restart LUNA_CLUSTER_COUNT counts old workers too (8 for 7 clusters).
    native = RestClient("t", global_per_second=50 // 8)
    budget = RestBudget(_Clusters(0, list(range(7)), {}), native, 50)
    for cluster in range(7):
        budget._record(cluster, 0.0)  # pyright: ignore[reportPrivateUsage]
    assert budget.rebalance() == 50 // 7 + (1 if 50 % 7 else 0)
    assert native.stats().global_per_second == budget.share
