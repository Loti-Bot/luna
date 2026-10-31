"""Metrics. Anything implementing :class:`MetricsSink` can receive Luna's measurements."""

from __future__ import annotations

from luna.metrics.base import CallbackSink, Labels, MetricsSink, MultiSink, NullSink, Properties
from luna.metrics.posthog import PostHogSink
from luna.metrics.prometheus import PrometheusSink

__all__ = (
    "CallbackSink",
    "Labels",
    "MetricsSink",
    "MultiSink",
    "NullSink",
    "PostHogSink",
    "PrometheusSink",
    "Properties",
)
