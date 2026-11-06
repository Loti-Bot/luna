"""Code shown in docs/observability.md; tests/test_docs_snippets.py checks it."""

from __future__ import annotations

import logging

from luna import Bot, Cog, Context
from luna.commands import command
from luna.errors import Forbidden, RateLimited
from luna.metrics.otel import OpenTelemetrySink

log = logging.getLogger(__name__)


def configure_logging() -> None:
    # [docs:levels]
    logging.basicConfig(level=logging.INFO)
    logging.getLogger("luna.core.gateway").setLevel(logging.DEBUG)
    # [/docs:levels]


class Greeter(Cog[Bot]):
    @command()
    async def hi(self, ctx: Context[Bot]) -> None:
        # [docs:errors]
        try:
            _ = await ctx.send("hi")
        except Forbidden as e:
            log.warning("missing permissions on %s (code %d, request %s)", e.route, e.code, e.request_id)
        except RateLimited as e:
            log.warning("still rate limited on %s after retries; retry in %.1fs", e.route, e.retry_after)
        # [/docs:errors]


def make_sink() -> OpenTelemetrySink:
    # [docs:otel]
    sink = OpenTelemetrySink()  # the global meter and tracer providers
    # [/docs:otel]
    return sink  # noqa: RET504 - the page shows the assignment on its own
