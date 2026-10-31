from __future__ import annotations

from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from typing import Literal, Protocol, override

__all__ = ("CallbackSink", "Labels", "Measurement", "MetricsSink", "MultiSink", "NullSink", "Properties")

type Labels = Mapping[str, str]
type Properties = Mapping[str, str | int | float | bool | None]


class MetricsSink(Protocol):
    """Receives measurements. Methods are called on the event loop and must not block.

    ``increment``/``gauge``/``observe`` are numeric time series (Prometheus, StatsD,
    OpenTelemetry). ``event`` is a discrete occurrence with properties (PostHog, Segment).
    A sink may ignore whichever half it does not support.
    """

    def increment(self, name: str, value: float = 1.0, labels: Labels | None = None) -> None: ...

    def gauge(self, name: str, value: float, labels: Labels | None = None) -> None: ...

    def observe(self, name: str, value: float, labels: Labels | None = None) -> None: ...

    def event(self, name: str, properties: Properties, distinct_id: str | None = None) -> None: ...

    async def start(self) -> None: ...

    async def close(self) -> None: ...


class NullSink:
    def increment(self, name: str, value: float = 1.0, labels: Labels | None = None) -> None:
        del name, value, labels

    def gauge(self, name: str, value: float, labels: Labels | None = None) -> None:
        del name, value, labels

    def observe(self, name: str, value: float, labels: Labels | None = None) -> None:
        del name, value, labels

    def event(self, name: str, properties: Properties, distinct_id: str | None = None) -> None:
        del name, properties, distinct_id

    async def start(self) -> None:
        pass

    async def close(self) -> None:
        pass


class MultiSink:
    """Fans every measurement out to several sinks."""

    __slots__: tuple[str, ...] = ("sinks",)

    sinks: tuple[MetricsSink, ...]

    def __init__(self, sinks: Sequence[MetricsSink]) -> None:
        self.sinks = tuple(sinks)

    def increment(self, name: str, value: float = 1.0, labels: Labels | None = None) -> None:
        for s in self.sinks:
            s.increment(name, value, labels)

    def gauge(self, name: str, value: float, labels: Labels | None = None) -> None:
        for s in self.sinks:
            s.gauge(name, value, labels)

    def observe(self, name: str, value: float, labels: Labels | None = None) -> None:
        for s in self.sinks:
            s.observe(name, value, labels)

    def event(self, name: str, properties: Properties, distinct_id: str | None = None) -> None:
        for s in self.sinks:
            s.event(name, properties, distinct_id)

    async def start(self) -> None:
        for s in self.sinks:
            await s.start()

    async def close(self) -> None:
        for s in self.sinks:
            await s.close()


@dataclass(frozen=True, slots=True)
class Measurement:
    kind: Literal["increment", "gauge", "observe", "event"]
    name: str
    value: float
    labels: Labels
    properties: Properties
    distinct_id: str | None = None

    @override
    def __repr__(self) -> str:
        return f"Measurement({self.kind} {self.name}={self.value} {dict(self.labels)})"


class CallbackSink:
    """Forwards everything to one function. Useful for StatsD, Datadog or tests."""

    __slots__: tuple[str, ...] = ("callback",)

    callback: Callable[[Measurement], None]

    def __init__(self, callback: Callable[[Measurement], None]) -> None:
        self.callback = callback

    def increment(self, name: str, value: float = 1.0, labels: Labels | None = None) -> None:
        self.callback(Measurement("increment", name, value, labels or {}, {}))

    def gauge(self, name: str, value: float, labels: Labels | None = None) -> None:
        self.callback(Measurement("gauge", name, value, labels or {}, {}))

    def observe(self, name: str, value: float, labels: Labels | None = None) -> None:
        self.callback(Measurement("observe", name, value, labels or {}, {}))

    def event(self, name: str, properties: Properties, distinct_id: str | None = None) -> None:
        self.callback(Measurement("event", name, 1.0, {}, properties, distinct_id))

    async def start(self) -> None:
        pass

    async def close(self) -> None:
        pass
