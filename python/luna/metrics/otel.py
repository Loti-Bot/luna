"""OpenTelemetry sink. Needs the ``otel`` extra: ``pip install luna[otel]``."""

from __future__ import annotations

from collections.abc import Mapping

try:
    from opentelemetry import metrics as otel_metrics
    from opentelemetry import trace as otel_trace
except ImportError as error:  # pragma: no cover - exercised only without the extra
    raise ImportError("OpenTelemetrySink needs the otel extra: pip install 'luna[otel]'") from error

from luna.metrics.base import Labels, Properties

__all__ = ("OpenTelemetrySink",)

type _Attribute = str | int | float | bool


class OpenTelemetrySink:
    """Uses the global meter and tracer providers unless others are passed. A no-op without an OpenTelemetry SDK."""

    __slots__: tuple[str, ...] = ("_counters", "_gauges", "_histograms", "_meter", "_tracer")

    _meter: otel_metrics.Meter
    _tracer: otel_trace.Tracer
    _counters: dict[str, otel_metrics.Counter]
    # The synchronous gauge is still exported under its provisional private name.
    _gauges: dict[str, otel_metrics._Gauge]
    _histograms: dict[str, otel_metrics.Histogram]

    def __init__(
        self,
        *,
        meter_provider: otel_metrics.MeterProvider | None = None,
        tracer_provider: otel_trace.TracerProvider | None = None,
        name: str = "luna",
    ) -> None:
        self._meter = otel_metrics.get_meter(name, meter_provider=meter_provider)
        self._tracer = otel_trace.get_tracer(name, tracer_provider=tracer_provider)
        self._counters = {}
        self._gauges = {}
        self._histograms = {}

    def increment(self, name: str, value: float = 1.0, labels: Labels | None = None) -> None:
        counter = self._counters.get(name)
        if counter is None:
            counter = self._counters[name] = self._meter.create_counter(name)
        counter.add(value, dict(labels) if labels else None)

    def gauge(self, name: str, value: float, labels: Labels | None = None) -> None:
        gauge = self._gauges.get(name)
        if gauge is None:
            gauge = self._gauges[name] = self._meter.create_gauge(name)
        gauge.set(value, dict(labels) if labels else None)

    def observe(self, name: str, value: float, labels: Labels | None = None) -> None:
        histogram = self._histograms.get(name)
        if histogram is None:
            histogram = self._histograms[name] = self._meter.create_histogram(name)
        histogram.record(value, dict(labels) if labels else None)

    def event(self, name: str, properties: Properties, distinct_id: str | None = None) -> None:
        # OpenTelemetry has no metric for discrete occurrences, so each becomes a zero-length span.
        attributes = _attributes(properties)
        if distinct_id is not None:
            attributes["luna.distinct_id"] = distinct_id
        self._tracer.start_span(name, attributes=attributes).end()

    async def start(self) -> None:
        pass

    async def close(self) -> None:
        # Flushing belongs to the providers, which the application owns and may share.
        pass


def _attributes(properties: Mapping[str, str | int | float | bool | None]) -> dict[str, _Attribute]:
    # OpenTelemetry attributes cannot be None.
    return {key: value for key, value in properties.items() if value is not None}
