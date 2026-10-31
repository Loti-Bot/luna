"""PostHog product analytics via the batch capture API.

Only ``event`` calls are sent; numeric series belong in Prometheus. Events are buffered and
posted from a worker thread, so a slow PostHog never blocks the event loop. The buffer is
bounded and drops the oldest events when PostHog is unreachable.
"""

from __future__ import annotations

import asyncio
import contextlib
import http.client
import logging
from collections import deque
from datetime import UTC, datetime
from urllib.parse import urlsplit

import msgspec

from luna.metrics.base import Labels, Properties

__all__ = ("PostHogSink",)

_log = logging.getLogger(__name__)


class _Capture(msgspec.Struct):
    event: str
    distinct_id: str
    properties: dict[str, str | int | float | bool | None]
    timestamp: str


class _Batch(msgspec.Struct):
    api_key: str
    batch: list[_Capture]


class PostHogSink:
    __slots__: tuple[str, ...] = (
        "_api_key",
        "_buffer",
        "_task",
        "batch_size",
        "default_distinct_id",
        "flush_interval",
        "host",
        "timeout",
    )

    host: str
    batch_size: int
    flush_interval: float
    timeout: float
    default_distinct_id: str
    _api_key: str
    _buffer: deque[_Capture]
    _task: asyncio.Task[None] | None

    def __init__(
        self,
        api_key: str,
        *,
        host: str = "https://us.i.posthog.com",
        default_distinct_id: str = "luna-bot",
        batch_size: int = 100,
        flush_interval: float = 10.0,
        max_buffer: int = 10_000,
        timeout: float = 10.0,
    ) -> None:
        if not host.startswith("https://"):
            msg = "PostHog host must use https"
            raise ValueError(msg)
        self._api_key = api_key
        self.host = host.rstrip("/")
        self.default_distinct_id = default_distinct_id
        self.batch_size = batch_size
        self.flush_interval = flush_interval
        self.timeout = timeout
        self._buffer = deque(maxlen=max_buffer)
        self._task = None

    def increment(self, name: str, value: float = 1.0, labels: Labels | None = None) -> None:
        del name, value, labels

    def gauge(self, name: str, value: float, labels: Labels | None = None) -> None:
        del name, value, labels

    def observe(self, name: str, value: float, labels: Labels | None = None) -> None:
        del name, value, labels

    def event(self, name: str, properties: Properties, distinct_id: str | None = None) -> None:
        self._buffer.append(
            _Capture(
                event=name,
                distinct_id=distinct_id or self.default_distinct_id,
                properties=dict(properties),
                timestamp=datetime.now(UTC).isoformat(),
            )
        )

    def _post(self, body: bytes) -> None:
        url = urlsplit(self.host)
        conn = http.client.HTTPSConnection(url.netloc, timeout=self.timeout)
        try:
            conn.request("POST", f"{url.path}/batch/", body=body, headers={"Content-Type": "application/json"})
            response = conn.getresponse()
            _ = response.read()
            if response.status >= 400:  # noqa: PLR2004
                msg = f"PostHog answered {response.status}"
                raise OSError(msg)
        finally:
            conn.close()

    async def flush(self) -> None:
        while self._buffer:
            batch = [self._buffer.popleft() for _ in range(min(self.batch_size, len(self._buffer)))]
            body = msgspec.json.encode(_Batch(api_key=self._api_key, batch=batch))
            try:
                await asyncio.to_thread(self._post, body)
            except OSError as e:
                _log.warning("PostHog flush failed, %d events dropped: %s", len(batch), e)
                return

    async def _run(self) -> None:
        while True:
            await asyncio.sleep(self.flush_interval)
            await self.flush()

    async def start(self) -> None:
        if self._task is None:
            self._task = asyncio.create_task(self._run(), name="luna-posthog-flush")

    async def close(self) -> None:
        if self._task is not None:
            _ = self._task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await self._task
            self._task = None
        await self.flush()
