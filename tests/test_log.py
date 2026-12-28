from __future__ import annotations

import asyncio
import logging
from collections.abc import Callable, Iterator
from typing import cast

import pytest

from luna import log
from luna._native import RestClient
from luna.errors import RateLimited, Unauthorized
from luna.rest import HTTPClient, Route
from tests.fakes import FakeDiscord, Reply


@pytest.fixture(autouse=True)
def _restore_levels() -> Iterator[None]:
    yield
    # caplog has put the logger levels back by now; push them so later tests see them at once.
    log.refresh()


def _rate_limited(_method: str, _path: str) -> Reply:
    return 429, {"retry-after": "0"}, b'{"retry_after": 0, "global": false}'


async def _hit(handler: Callable[[str, str], Reply], route: Route, expected: type[Exception]) -> None:
    async with FakeDiscord(handler) as fake:
        http = HTTPClient(RestClient("t", base_url=fake.base_url, max_retries=0))
        with pytest.raises(expected):
            _ = await http.raw(route)


def _core_records(caplog: pytest.LogCaptureFixture, name: str) -> list[logging.LogRecord]:
    return [record for record in caplog.records if record.name == name]


def test_rust_events_reach_python_logging(caplog: pytest.LogCaptureFixture) -> None:
    caplog.set_level(logging.WARNING, logger=log.CORE_LOGGER)
    log.refresh()

    asyncio.run(_hit(_rate_limited, Route.of("GET", "/channels/{channel_id}", channel_id=1), RateLimited))
    asyncio.run(
        _hit(
            lambda _method, _path: (401, {}, b'{"code": 0, "message": "401: Unauthorized"}'),
            Route.of("GET", "/x"),
            Unauthorized,
        )
    )
    log.flush()

    records = _core_records(caplog, "luna.core.http")
    warning = next(record for record in records if record.getMessage().startswith("rate limited"))
    assert warning.levelno == logging.WARNING
    fields = cast("dict[str, str]", warning.__dict__["fields"])
    assert fields["route"] == "GET /channels/{channel_id}"
    assert "route=GET /channels/{channel_id}" in warning.getMessage()
    assert warning.pathname.endswith("http.rs")
    error = next(record for record in records if "rejected the bot token" in record.getMessage())
    assert error.levelno == logging.ERROR


def test_disabled_level_is_not_forwarded(caplog: pytest.LogCaptureFixture) -> None:
    caplog.set_level(logging.ERROR, logger=log.CORE_LOGGER)
    log.refresh()
    log.flush()
    before = log.stats().queued

    asyncio.run(_hit(_rate_limited, Route.of("GET", "/x"), RateLimited))
    log.flush()

    assert not _core_records(caplog, "luna.core.http")
    # The warning was filtered in Rust, before it was formatted or queued.
    assert log.stats().queued == before


def test_child_logger_level_overrides_parent(caplog: pytest.LogCaptureFixture) -> None:
    caplog.set_level(logging.ERROR, logger=log.CORE_LOGGER)
    caplog.set_level(logging.WARNING, logger="luna.core.http")
    log.refresh()

    asyncio.run(_hit(_rate_limited, Route.of("GET", "/x"), RateLimited))
    log.flush()

    assert any(record.levelno == logging.WARNING for record in _core_records(caplog, "luna.core.http"))
