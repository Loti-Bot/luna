from __future__ import annotations

import asyncio
import logging
import math
import re
import socket
from typing import override

import msgspec
import pytest

from luna.metrics import CallbackSink, MetricsSink, MultiSink, NullSink, PostHogSink, PrometheusSink
from luna.metrics.base import Measurement


def test_callback_sink_reports_each_kind_with_empty_defaults() -> None:
    seen: list[Measurement] = []
    sink = CallbackSink(seen.append)
    sink.increment("commands")
    sink.gauge("latency", 0.25, {"shard": "0"})
    sink.observe("duration", 1.5)
    sink.event("joined", {"guild": 1}, distinct_id="u1")
    assert [
        (measurement.kind, measurement.name, measurement.value, dict(measurement.labels)) for measurement in seen
    ] == [
        ("increment", "commands", 1.0, {}),
        ("gauge", "latency", 0.25, {"shard": "0"}),
        ("observe", "duration", 1.5, {}),
        ("event", "joined", 1.0, {}),
    ]
    assert seen[3].properties == {"guild": 1}
    assert seen[3].distinct_id == "u1"
    assert repr(seen[1]) == "Measurement(gauge latency=0.25 {'shard': '0'})"


def test_multi_sink_fans_out_and_starts_and_closes_every_sink() -> None:
    first: list[Measurement] = []
    second: list[Measurement] = []
    lifecycle: list[str] = []

    class Tracked(CallbackSink):
        @override
        async def start(self) -> None:
            lifecycle.append("start")

        @override
        async def close(self) -> None:
            lifecycle.append("close")

    sinks: list[MetricsSink] = [Tracked(first.append), CallbackSink(second.append), NullSink()]
    multi = MultiSink(sinks)

    async def main() -> None:
        await multi.start()
        multi.increment("a", 2.0, {"k": "v"})
        multi.gauge("b", 3.0)
        multi.observe("c", 4.0)
        multi.event("d", {})
        await multi.close()

    asyncio.run(main())
    assert [measurement.kind for measurement in first] == ["increment", "gauge", "observe", "event"]
    assert first == second
    assert lifecycle == ["start", "close"]


def test_prometheus_renders_counters_gauges_and_cumulative_histograms() -> None:
    sink = PrometheusSink(buckets=[1.0, 0.1])
    sink.increment("luna.commands", labels={"name": "ping"})
    sink.increment("luna.commands", 2, labels={"name": "ping"})
    sink.gauge("luna_latency", 0.5)
    sink.gauge("luna_latency", 0.25)
    for value in (0.05, 0.1, 0.5, 5.0):
        sink.observe("luna_duration", value)
    assert sink.render().splitlines() == [
        "# TYPE luna_commands counter",
        'luna_commands{name="ping"} 3.0',
        "# TYPE luna_latency gauge",
        "luna_latency 0.25",
        "# TYPE luna_duration histogram",
        # Buckets are sorted and include their upper bound; 5.0 lands only in +Inf.
        'luna_duration_bucket{le="0.1"} 2',
        'luna_duration_bucket{le="1.0"} 3',
        'luna_duration_bucket{le="+Inf"} 4',
        "luna_duration_sum 5.65",
        "luna_duration_count 4",
    ]


def test_prometheus_escapes_label_values_and_normalises_names() -> None:
    sink = PrometheusSink()
    sink.increment("cmd-errors", labels={"error type": 'bad "quote"\\\nnext'})
    sink.gauge("inf", math.inf)
    sink.gauge("neg", -math.inf)
    lines = sink.render().splitlines()
    assert 'cmd_errors{error_type="bad \\"quote\\"\\\\\\nnext"} 1.0' in lines
    assert "inf +Inf" in lines
    assert "neg -Inf" in lines


def test_prometheus_label_order_does_not_split_a_series() -> None:
    sink = PrometheusSink()
    sink.increment("hits", labels={"a": "1", "b": "2"})
    sink.increment("hits", labels={"b": "2", "a": "1"})
    assert 'hits{a="1",b="2"} 2.0' in sink.render().splitlines()


def test_prometheus_nan_counts_but_lands_in_no_finite_bucket() -> None:
    sink = PrometheusSink(buckets=[1.0])
    sink.observe("d", math.nan)
    lines = sink.render().splitlines()
    assert 'd_bucket{le="1.0"} 0' in lines
    assert 'd_bucket{le="+Inf"} 1' in lines
    assert "d_count 1" in lines


def test_prometheus_caps_new_series_but_keeps_updating_existing_ones() -> None:
    sink = PrometheusSink(max_series=2)
    sink.increment("a")
    sink.gauge("b", 1.0)
    sink.increment("c")
    sink.gauge("d", 1.0)
    sink.observe("e", 1.0)
    sink.increment("a")
    sink.gauge("b", 7.0)
    rendered = sink.render()
    assert "a 2.0" in rendered
    assert "b 7.0" in rendered
    for dropped in ("c ", "d ", "e_"):
        assert dropped not in rendered


def test_prometheus_ignores_events() -> None:
    sink = PrometheusSink()
    sink.event("joined", {"guild": 1})
    assert sink.render() == "\n"


def _free_port() -> int:
    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        port: int = probe.getsockname()[1]  # pyright: ignore[reportAny]
        return port


async def _get(port: int, request: bytes) -> bytes:
    reader, writer = await asyncio.open_connection("127.0.0.1", port)
    writer.write(request)
    await writer.drain()
    data = await reader.read()
    writer.close()
    return data


def test_prometheus_serves_metrics_and_404s_everything_else() -> None:
    port = _free_port()
    sink = PrometheusSink(port=port)
    sink.increment("up")

    async def main() -> tuple[bytes, bytes, bytes]:
        await sink.start()
        await sink.start()  # a second start keeps the running server
        try:
            ok = await _get(port, b"GET /metrics?x=1 HTTP/1.1\r\n\r\n")
            missing = await _get(port, b"GET / HTTP/1.1\r\n\r\n")
            post = await _get(port, b"POST /metrics HTTP/1.1\r\n\r\n")
        finally:
            await sink.close()
            await sink.close()
        return ok, missing, post

    ok, missing, post = asyncio.run(main())
    assert ok.startswith(b"HTTP/1.1 200 OK\r\n")
    assert ok.endswith(b"\r\n\r\n# TYPE up counter\nup 1.0\n")
    assert missing.startswith(b"HTTP/1.1 404 Not Found\r\n")
    assert post.startswith(b"HTTP/1.1 404 Not Found\r\n")


def test_prometheus_drops_oversized_request_lines() -> None:
    port = _free_port()
    sink = PrometheusSink(port=port)

    async def main() -> bytes:
        await sink.start()
        try:
            return await _get(port, b"GET /" + b"a" * 9000 + b" HTTP/1.1\r\n\r\n")
        finally:
            await sink.close()

    assert asyncio.run(main()) == b""


class RecordingPostHog(PostHogSink):
    __slots__: tuple[str, ...] = ("fail", "posted")

    posted: list[bytes]
    fail: bool

    def __init__(self, *, batch_size: int = 100, max_buffer: int = 10_000) -> None:
        super().__init__("key", batch_size=batch_size, max_buffer=max_buffer, flush_interval=0.01)
        self.posted = []
        self.fail = False

    @override
    def _post(self, body: bytes) -> None:
        if self.fail:
            raise OSError("PostHog answered 503")
        self.posted.append(body)


class _Capture(msgspec.Struct):
    event: str
    distinct_id: str
    properties: dict[str, str | int | float | bool | None]


class _Batch(msgspec.Struct):
    api_key: str
    batch: list[_Capture]


def _batches(sink: RecordingPostHog) -> list[list[tuple[str, str]]]:
    decoded = [msgspec.json.decode(body, type=_Batch) for body in sink.posted]
    assert all(batch.api_key == "key" for batch in decoded)
    return [[(capture.event, capture.distinct_id) for capture in batch.batch] for batch in decoded]


def test_posthog_needs_https() -> None:
    with pytest.raises(ValueError, match="https"):
        _ = PostHogSink("key", host="http://posthog.local")


def test_posthog_sends_only_events_in_batches() -> None:
    sink = RecordingPostHog(batch_size=2)
    sink.increment("ignored")
    sink.gauge("ignored", 1.0)
    sink.observe("ignored", 1.0)
    for index in range(3):
        sink.event(f"e{index}", {"n": index}, distinct_id="user" if index == 1 else None)

    asyncio.run(sink.flush())
    assert _batches(sink) == [[("e0", "luna-bot"), ("e1", "user")], [("e2", "luna-bot")]]


def test_posthog_buffer_drops_the_oldest_events() -> None:
    sink = RecordingPostHog(max_buffer=2)
    for index in range(3):
        sink.event(f"e{index}", {})
    asyncio.run(sink.flush())
    assert _batches(sink) == [[("e1", "luna-bot"), ("e2", "luna-bot")]]


def test_posthog_failed_flush_drops_one_batch_and_keeps_the_rest(caplog: pytest.LogCaptureFixture) -> None:
    sink = RecordingPostHog(batch_size=1)
    sink.event("lost", {})
    sink.event("kept", {})
    sink.fail = True
    with caplog.at_level(logging.WARNING, logger="luna.metrics.posthog"):
        asyncio.run(sink.flush())
    assert "1 events dropped" in caplog.text
    sink.fail = False
    asyncio.run(sink.flush())
    assert _batches(sink) == [[("kept", "luna-bot")]]


def test_posthog_flushes_periodically_and_on_close() -> None:
    sink = RecordingPostHog()

    async def main() -> None:
        await sink.start()
        await sink.start()
        sink.event("periodic", {})
        for _ in range(100):
            if sink.posted:
                break
            await asyncio.sleep(0.01)
        sink.event("final", {})
        await sink.close()
        await sink.close()

    asyncio.run(main())
    assert [event_name for batch in _batches(sink) for event_name, _ in batch] == ["periodic", "final"]


@pytest.mark.xfail(
    strict=True, reason="bug: names starting with a digit are emitted as-is, which breaks the whole scrape"
)
def test_prometheus_names_are_valid_even_when_they_start_with_a_digit() -> None:
    sink = PrometheusSink()
    sink.increment("5xx_errors", labels={"2nd": "x"})
    valid_name = re.compile(r"[a-zA-Z_:][a-zA-Z0-9_:]*")
    valid_label = re.compile(r"[a-zA-Z_][a-zA-Z0-9_]*")
    for line in sink.render().splitlines():
        if line.startswith("#"):
            continue
        name, _, rest = line.partition(" ")[0].partition("{")
        assert valid_name.fullmatch(name), name
        for found in re.finditer(r'([^,{}=]+)="', rest):
            label = found.group(1)
            assert valid_label.fullmatch(label), label
