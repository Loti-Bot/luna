"""Shares one token's global REST limit between a bot's clusters by what each one needs.

Every cluster works all the shares out from the same reports, so together they stay within the
limit. An even split would leave idle clusters' budget unused while a busy one queues.
"""

from __future__ import annotations

import asyncio
import contextlib
import logging
import time
from collections import deque
from collections.abc import Iterable, Mapping

import msgspec

from luna._native import RestClient
from luna.cluster.mesh import ClusterClient, ClusterMessage
from luna.errors import ClusterRequestError

__all__ = ("RestBudget", "allocate")

_log = logging.getLogger("luna.cluster")

TOPIC = "luna:rest-budget"
INTERVAL = 0.5
# Seconds. A share follows the busiest report in this window, so it rises at once and falls slowly.
REMEMBER = 2.0
# Asked for on top of measured demand, so a cluster can absorb a burst until the next report.
HEADROOM = 1.5
SPARE = 4.0


class Report(msgspec.Struct, frozen=True):
    demand: float
    """Requests a second, the queue included."""


def allocate(total: int, clusters: Iterable[int], demands: Mapping[int, float]) -> dict[int, int]:
    """Each cluster's requests a second, adding up to at most ``total``.

    Clusters missing from ``demands`` get the even split. The others ask for their demand with
    headroom; when the asks fit, each gets its ask and the rest is spread evenly, and when they
    don't, the smallest asks are met in full and the larger ones share what remains equally.
    Every cluster gets at least one request a second.
    """
    cluster_ids = sorted(set(clusters))
    if not cluster_ids:
        return {}

    even_share = max(1, total // len(cluster_ids))
    shares = {cluster: even_share for cluster in cluster_ids if cluster not in demands}
    sharing = [cluster for cluster in cluster_ids if cluster in demands]
    if not sharing:
        return shares

    pool = max(len(sharing), total - sum(shares.values()))
    asks = {cluster: max(1.0, demands[cluster] * HEADROOM + SPARE) for cluster in sharing}

    exact: dict[int, float] = {}
    remaining = float(pool)
    for served_count, cluster in enumerate(sorted(sharing, key=lambda cluster: (asks[cluster], cluster))):
        exact[cluster] = min(asks[cluster], remaining / (len(sharing) - served_count))
        remaining -= exact[cluster]

    for cluster in sharing:
        exact[cluster] += remaining / len(sharing)

    rounded = {cluster: max(1, int(exact[cluster])) for cluster in sharing}
    leftover = pool - sum(rounded.values())
    most_rounded_down = sorted(sharing, key=lambda cluster: (rounded[cluster] - exact[cluster], cluster))
    for cluster in most_rounded_down[: max(0, leftover)]:
        rounded[cluster] += 1

    shares.update(rounded)
    return shares


class RestBudget:
    """Keeps this cluster's share of the global limit in step with the other clusters."""

    _cluster: ClusterClient
    _rest: RestClient
    _total: int
    _reports: dict[int, deque[tuple[float, float]]]
    _task: asyncio.Task[None] | None
    _counted: tuple[float, int] | None
    share: int

    def __init__(self, cluster: ClusterClient, rest: RestClient, total: int) -> None:
        self._cluster = cluster
        self._rest = rest
        self._total = total
        self._reports = {}
        self._task = None
        self._counted = None
        self.share = rest.stats().global_per_second

    def start(self) -> None:
        if self._task is not None:
            return

        self._cluster.add_handler(TOPIC, self._on_report)
        self._task = asyncio.create_task(self._run(), name="luna-rest-budget")

    async def stop(self) -> None:
        if self._task is None:
            return

        _ = self._task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await self._task
        self._task = None
        _ = self._cluster.remove_handler(TOPIC)

    def demands(self) -> dict[int, float]:
        """The busiest recent report of each cluster that sends them."""
        cutoff = time.monotonic() - REMEMBER
        demands: dict[int, float] = {}

        for cluster, reports in self._reports.items():
            while reports and reports[0][0] < cutoff:
                _ = reports.popleft()
            if reports:
                demands[cluster] = max(demand for _, demand in reports)

        return demands

    def _record(self, cluster: int, demand: float) -> None:
        self._reports.setdefault(cluster, deque()).append((time.monotonic(), demand))

    def _latest(self) -> Report:
        reports = self._reports.get(self._cluster.id)
        return Report(reports[-1][1] if reports else 0.0)

    async def _on_report(self, message: ClusterMessage) -> Report:
        self._record(message.source, message.decode(Report).demand)
        return self._latest()

    def measure(self) -> float:
        stats = self._rest.stats()
        now = time.monotonic()
        request_count = stats.urgent_requests + stats.normal_requests

        previous = self._counted
        self._counted = (now, request_count)
        if previous is None or now <= previous[0]:
            return 0.0

        previous_time, previous_count = previous
        rate = (request_count - previous_count) / (now - previous_time)
        # A queue is demand the share did not cover; asking for it over one interval clears it.
        return rate + (stats.urgent_queued + stats.normal_queued) / INTERVAL

    def rebalance(self) -> int:
        clusters = self._cluster.clusters
        # Until the peer table arrives a worker sees only itself, and would take the whole limit.
        # LUNA_CLUSTER_COUNT can't say how many to expect: it counts the workers alive at spawn,
        # old ones included during a rolling restart.
        if len(clusters) < 2:  # noqa: PLR2004
            return self.share

        shares = allocate(self._total, clusters, self.demands())
        new_share = shares.get(self._cluster.id, self.share)
        if new_share != self.share:
            _log.debug("rest budget: %d -> %d requests/s", self.share, new_share)
            self._rest.set_global_per_second(new_share)
            self.share = new_share

        return new_share

    async def exchange(self) -> None:
        self._record(self._cluster.id, self.measure())
        replies = await self._cluster.broadcast(
            TOPIC, self._latest(), type=Report, within=INTERVAL * 2, include_self=False
        )
        for cluster, reply in replies.items():
            # A cluster on a release without the handler answers with an error and keeps its even split.
            if not isinstance(reply, ClusterRequestError):
                self._record(cluster, reply.demand)
        _ = self.rebalance()

    async def _run(self) -> None:
        while True:
            await asyncio.sleep(INTERVAL)
            try:
                await self.exchange()
            except Exception:  # noqa: BLE001 - a missed round keeps the last share
                _log.exception("rest budget round failed")
