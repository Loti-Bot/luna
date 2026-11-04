"""Prometheus text exposition without a client library dependency.

The endpoint binds to 127.0.0.1 by default. Metric labels include guild-independent values
only, but command names and code locations are still internal details; expose the port
beyond the host only behind something that authenticates scrapers.
"""

from __future__ import annotations

import asyncio
import math
import re
from bisect import bisect_left
from collections.abc import Sequence
from dataclasses import dataclass, field

from luna.metrics.base import Labels, Properties

__all__ = ("PrometheusSink",)

DEFAULT_BUCKETS: tuple[float, ...] = (0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0, 30.0)
_NAME = re.compile(r"[^a-zA-Z0-9_:]")
_MAX_REQUEST_LINE = 8192

type _Key = tuple[str, tuple[tuple[str, str], ...]]


def _key(name: str, labels: Labels | None) -> _Key:
    return (_NAME.sub("_", name), tuple(sorted((labels or {}).items())))


def _escape(value: str) -> str:
    return value.replace("\\", "\\\\").replace("\n", "\\n").replace('"', '\\"')


def _fmt_labels(labels: Sequence[tuple[str, str]], extra: tuple[str, str] | None = None) -> str:
    items = [*labels, extra] if extra else list(labels)
    if not items:
        return ""
    return "{" + ",".join(f'{_NAME.sub("_", k)}="{_escape(v)}"' for k, v in items) + "}"


def _fmt_value(v: float) -> str:
    if math.isinf(v):
        return "+Inf" if v > 0 else "-Inf"
    return repr(float(v))


@dataclass(slots=True)
class _Histogram:
    buckets: tuple[float, ...]
    counts: list[int]
    """Observations in each bucket alone; :meth:`cumulative` gives Prometheus' running totals."""
    total: float = 0.0
    count: int = 0

    def observe(self, value: float) -> None:
        self.total += value
        self.count += 1
        i = bisect_left(self.buckets, value)
        # The comparison also keeps NaN out of every bucket.
        if i < len(self.buckets) and value <= self.buckets[i]:
            self.counts[i] += 1

    def cumulative(self) -> list[int]:
        out: list[int] = []
        running = 0
        for c in self.counts:
            running += c
            out.append(running)
        return out


@dataclass(slots=True)
class _Registry:
    counters: dict[_Key, float] = field(default_factory=dict[_Key, float])
    gauges: dict[_Key, float] = field(default_factory=dict[_Key, float])
    histograms: dict[_Key, _Histogram] = field(default_factory=dict[_Key, _Histogram])


class PrometheusSink:
    __slots__: tuple[str, ...] = ("_buckets", "_keys", "_registry", "_server", "host", "max_series", "port")

    host: str
    port: int
    max_series: int
    _buckets: tuple[float, ...]
    _registry: _Registry
    _server: asyncio.Server | None
    _keys: dict[tuple[str, tuple[tuple[str, str], ...]], _Key]
    """Normalised series keys by name and labels as given, so hot paths skip the regex and sort."""

    def __init__(
        self,
        *,
        host: str = "127.0.0.1",
        port: int = 9464,
        buckets: Sequence[float] = DEFAULT_BUCKETS,
        max_series: int = 50_000,
    ) -> None:
        self.host = host
        self.port = port
        self.max_series = max_series
        self._buckets = tuple(sorted(buckets))
        self._registry = _Registry()
        self._server = None
        self._keys = {}

    def _key(self, name: str, labels: Labels | None) -> _Key:
        given = (name, tuple(labels.items()) if labels else ())
        k = self._keys.get(given)
        if k is None:
            # Label order can differ between callers, so this can outgrow the series count.
            if len(self._keys) >= self.max_series:
                self._keys.clear()
            k = self._keys[given] = _key(name, labels)
        return k

    def _room(self) -> bool:
        r = self._registry
        return len(r.counters) + len(r.gauges) + len(r.histograms) < self.max_series

    def increment(self, name: str, value: float = 1.0, labels: Labels | None = None) -> None:
        k = self._key(name, labels)
        if k in self._registry.counters or self._room():
            self._registry.counters[k] = self._registry.counters.get(k, 0.0) + value

    def gauge(self, name: str, value: float, labels: Labels | None = None) -> None:
        k = self._key(name, labels)
        if k in self._registry.gauges or self._room():
            self._registry.gauges[k] = value

    def observe(self, name: str, value: float, labels: Labels | None = None) -> None:
        k = self._key(name, labels)
        h = self._registry.histograms.get(k)
        if h is None:
            if not self._room():
                return
            h = self._registry.histograms[k] = _Histogram(self._buckets, [0] * len(self._buckets))
        h.observe(value)

    def event(self, name: str, properties: Properties, distinct_id: str | None = None) -> None:
        del name, properties, distinct_id

    def render(self) -> str:
        lines: list[str] = []
        seen: set[str] = set()

        def header(name: str, kind: str) -> None:
            if name not in seen:
                seen.add(name)
                lines.append(f"# TYPE {name} {kind}")

        for (name, labels), value in sorted(self._registry.counters.items()):
            header(name, "counter")
            lines.append(f"{name}{_fmt_labels(labels)} {_fmt_value(value)}")
        for (name, labels), value in sorted(self._registry.gauges.items()):
            header(name, "gauge")
            lines.append(f"{name}{_fmt_labels(labels)} {_fmt_value(value)}")
        for (name, labels), h in sorted(self._registry.histograms.items(), key=lambda kv: kv[0]):
            header(name, "histogram")
            for bound, count in zip(h.buckets, h.cumulative(), strict=True):
                lines.append(f"{name}_bucket{_fmt_labels(labels, ('le', _fmt_value(bound)))} {count}")
            lines.append(f"{name}_bucket{_fmt_labels(labels, ('le', '+Inf'))} {h.count}")
            lines.append(f"{name}_sum{_fmt_labels(labels)} {_fmt_value(h.total)}")
            lines.append(f"{name}_count{_fmt_labels(labels)} {h.count}")
        return "\n".join(lines) + "\n"

    async def _handle(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        try:
            request = await asyncio.wait_for(reader.readline(), timeout=5)
            if len(request) > _MAX_REQUEST_LINE:
                return
            parts = request.split()
            ok = len(parts) >= 2 and parts[0] == b"GET" and parts[1].split(b"?")[0] == b"/metrics"  # noqa: PLR2004
            body = self.render().encode() if ok else b"not found\n"
            status = b"200 OK" if ok else b"404 Not Found"
            head = b"HTTP/1.1 %s\r\nContent-Type: text/plain; version=0.0.4\r\nContent-Length: %d\r\n"
            writer.write(head % (status, len(body)) + b"Connection: close\r\n\r\n" + body)
            await writer.drain()
        except (TimeoutError, ConnectionError):
            pass
        finally:
            writer.close()

    async def start(self) -> None:
        if self._server is None:
            self._server = await asyncio.start_server(self._handle, self.host, self.port)

    async def close(self) -> None:
        if self._server is not None:
            self._server.close()
            await self._server.wait_closed()
            self._server = None
