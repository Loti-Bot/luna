from __future__ import annotations

import asyncio

from opentelemetry.sdk.metrics import MeterProvider
from opentelemetry.sdk.metrics.export import InMemoryMetricReader, MetricsData
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import SimpleSpanProcessor
from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter

from luna.metrics import MetricsSink
from luna.metrics.otel import OpenTelemetrySink


def _points(data: MetricsData | None) -> dict[str, list[tuple[dict[str, object], object]]]:
    assert data is not None
    metrics = [
        metric for resource in data.resource_metrics for scope in resource.scope_metrics for metric in scope.metrics
    ]
    points: dict[str, list[tuple[dict[str, object], object]]] = {}

    for metric in metrics:
        for point in metric.data.data_points:
            value: object = getattr(point, "value", None) or getattr(point, "sum", None)
            points.setdefault(metric.name, []).append((dict(point.attributes or {}), value))

    return points


def test_otel_sink_records_metrics_and_events() -> None:
    reader = InMemoryMetricReader()
    spans = InMemorySpanExporter()
    tracer_provider = TracerProvider()
    tracer_provider.add_span_processor(SimpleSpanProcessor(spans))
    sink: MetricsSink = OpenTelemetrySink(
        meter_provider=MeterProvider(metric_readers=[reader]), tracer_provider=tracer_provider
    )

    asyncio.run(sink.start())
    sink.increment("luna_commands_total", labels={"command": "ping"})
    sink.increment("luna_commands_total", 2, labels={"command": "ping"})
    sink.gauge("luna_guilds", 12)
    sink.observe("luna_command_duration_seconds", 0.25, {"command": "ping"})
    sink.event("command_used", {"command": "ping", "guild": None}, distinct_id="u1")
    asyncio.run(sink.close())

    points = _points(reader.get_metrics_data())
    assert points["luna_commands_total"] == [({"command": "ping"}, 3)]
    assert points["luna_guilds"] == [({}, 12)]
    assert points["luna_command_duration_seconds"] == [({"command": "ping"}, 0.25)]
    [span] = spans.get_finished_spans()
    assert span.name == "command_used"
    assert dict(span.attributes or {}) == {"command": "ping", "luna.distinct_id": "u1"}
