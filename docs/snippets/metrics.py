"""Code shown in docs/metrics.md; tests/test_docs_snippets.py checks it."""

from __future__ import annotations

import logging
import os
from pathlib import Path

from luna import Bot, WatchdogConfig
from luna.events import LoopBlocked
from luna.metrics import CallbackSink, MetricsSink, PostHogSink, PrometheusSink
from luna.metrics.base import Measurement

log = logging.getLogger(__name__)


# [docs:sinks]
def make_bot() -> Bot:
    sinks: list[MetricsSink] = [PrometheusSink(port=9464)]  # serves /metrics on 127.0.0.1:9464
    if key := os.environ.get("POSTHOG_API_KEY"):
        sinks.append(PostHogSink(key))
    return Bot(os.environ["DISCORD_TOKEN"], metrics=sinks)


# [/docs:sinks]


# [docs:callback]
def forward(measurement: Measurement) -> None:
    # measurement.kind is "increment", "gauge", "observe" or "event".
    log.debug("%s %s=%s %s", measurement.kind, measurement.name, measurement.value, dict(measurement.labels))


statsd = CallbackSink(forward)
# [/docs:callback]


# [docs:watchdog]
def watched_bot() -> Bot:
    bot = Bot(
        os.environ["DISCORD_TOKEN"],
        # Frames under these path prefixes are skipped when naming the line that blocked.
        watchdog=WatchdogConfig(threshold=0.5, ignore_paths=(str(Path(__file__).parent / "vendor"),)),
    )

    @bot.listen(LoopBlocked)
    async def on_block(event: LoopBlocked) -> None:
        log.warning("event loop blocked %.2fs at %s", event.duration, event.location)

    return bot


# [/docs:watchdog]
