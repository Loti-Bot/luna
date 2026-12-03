"""Rate limiting against a fake that enforces its own limits: global, per-route and shared 429s,
concurrent use of one bucket, and the invalid request (Cloudflare) budget."""

from __future__ import annotations

import asyncio
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import override

import pytest

from luna._native import RestClient
from luna.errors import RateLimited, RequestsHalted
from luna.rest import File, HTTPClient, Route, urgent
from tests.fakes import FakeDiscord, Reply

OK = b'{"ok": true}'


def _route(channel: int) -> Route:
    return Route.of("GET", "/channels/{channel_id}/messages", channel_id=channel)


def test_global_429_holds_every_route() -> None:
    calls = 0

    def handler(_method: str, _path: str) -> Reply:
        nonlocal calls
        calls += 1
        if calls == 1:
            return (
                429,
                {"x-ratelimit-global": "true", "x-ratelimit-scope": "global"},
                b'{"retry_after": 0.3, "global": true}',
            )
        return 200, {}, OK

    async def main() -> None:
        async with FakeDiscord(handler) as fake:
            http = HTTPClient(RestClient("t", base_url=fake.base_url, max_retries=0))
            with pytest.raises(RateLimited):
                _ = await http.raw(_route(1))
            start = time.perf_counter()
            assert await http.raw(_route(2)) == OK
            assert time.perf_counter() - start >= 0.25, "another route went out during the global block"
            stats = http.stats()
            assert stats.global_rate_limited == 1
            assert stats.invalid_too_many_requests == 1

    asyncio.run(main())


def test_route_429_holds_only_its_bucket() -> None:
    def handler(_method: str, path: str) -> Reply:
        if path.endswith("/channels/1/messages"):
            return (
                429,
                {"x-ratelimit-scope": "user", "x-ratelimit-reset-after": "5"},
                b'{"retry_after": 5, "global": false}',
            )
        return 200, {"x-ratelimit-limit": "5", "x-ratelimit-remaining": "4", "x-ratelimit-reset-after": "1"}, OK

    async def main() -> None:
        async with FakeDiscord(handler) as fake:
            http = HTTPClient(RestClient("t", base_url=fake.base_url, max_retries=0))
            with pytest.raises(RateLimited) as info:
                _ = await http.raw(_route(1))
            assert info.value.retry_after == pytest.approx(5.0)
            start = time.perf_counter()
            assert await http.raw(_route(2)) == OK
            assert time.perf_counter() - start < 1.0, "a per-route 429 delayed another channel"
            assert http.stats().global_rate_limited == 0

    asyncio.run(main())


def test_shared_429_is_retried_without_spending_the_budget() -> None:
    calls = 0

    def handler(_method: str, _path: str) -> Reply:
        nonlocal calls
        calls += 1
        if calls <= 2:
            return 429, {"x-ratelimit-scope": "shared", "retry-after": "1"}, b'{"retry_after": 0.05, "global": false}'
        return 200, {"x-ratelimit-limit": "5", "x-ratelimit-remaining": "4", "x-ratelimit-reset-after": "1"}, OK

    async def main() -> None:
        async with FakeDiscord(handler) as fake:
            http = HTTPClient(RestClient("t", base_url=fake.base_url, max_retries=3))
            start = time.perf_counter()
            assert await http.raw(_route(1)) == OK
            # The body's retry_after (0.05 s) is more precise than the whole-second header.
            assert time.perf_counter() - start < 0.9
            stats = http.stats()
            assert stats.shared_rate_limited == 2
            assert stats.invalid_total == 0

    asyncio.run(main())


def test_concurrent_requests_respect_a_small_bucket() -> None:
    """Many tasks on one bucket of 2 per 0.25 s: the fake 429s anything over the limit."""
    limit, window = 2, 0.25
    sent: list[float] = []
    rejected = 0

    def handler(_method: str, _path: str) -> Reply:
        nonlocal rejected
        now = time.perf_counter()
        start = sent[0] + window * int((now - sent[0]) / window) if sent else now
        used = sum(1 for t in sent if t >= start)
        if used >= limit:
            rejected += 1
            after = f"{start + window - now:.3f}"
            return (
                429,
                {"x-ratelimit-scope": "user", "x-ratelimit-reset-after": after},
                b'{"retry_after": %s}' % after.encode(),
            )
        sent.append(now)
        headers = {
            "x-ratelimit-limit": str(limit),
            "x-ratelimit-remaining": str(limit - used - 1),
            "x-ratelimit-reset-after": f"{start + window - now:.3f}",
            "x-ratelimit-bucket": "small",
        }
        return 200, headers, OK

    async def main() -> None:
        async with FakeDiscord(handler) as fake:
            http = HTTPClient(RestClient("t", base_url=fake.base_url, max_retries=5))
            bodies = await asyncio.gather(*(http.raw(_route(1)) for _ in range(12)))
            assert bodies == [OK] * 12
            # Bucket windows start on Discord's clock and ours lags by one round trip, so a
            # rare boundary 429 is tolerated; a client that ignored the bucket would see ~10.
            assert rejected <= 1, f"{rejected} requests went over the bucket"

    asyncio.run(main())


def test_429_storm_stops_at_the_invalid_request_budget() -> None:
    async def main() -> None:
        async with FakeDiscord(lambda _m, _p: (429, {"x-ratelimit-scope": "user"}, b'{"retry_after": 0}')) as fake:
            http = HTTPClient(
                RestClient("t", base_url=fake.base_url, max_retries=100, invalid_limit=20, invalid_halt_ratio=0.5)
            )
            results = await asyncio.gather(*(http.raw(_route(c)) for c in range(8)), return_exceptions=True)
            assert all(isinstance(r, (RequestsHalted, RateLimited)) for r in results), results
            assert any(isinstance(r, RequestsHalted) for r in results)
            stats = http.stats()
            # Requests already past the guard when the threshold is crossed still land, at most
            # one per task.
            assert 10 <= len(fake.requests) <= 10 + 8, len(fake.requests)
            assert stats.invalid_too_many_requests == len(fake.requests)
            with pytest.raises(RequestsHalted):
                _ = await http.raw(_route(99))

    asyncio.run(main())


def test_attachments_arrive_intact() -> None:
    data = bytes(range(256)) * 4096

    async def main() -> None:
        async with FakeDiscord(lambda _m, _p: (200, {}, OK)) as fake:
            http = HTTPClient(RestClient("t", base_url=fake.base_url))
            route = Route.of("POST", "/channels/{channel_id}/messages", channel_id=1)
            _ = await http.raw(route, json=b'{"content": "x"}', files=[File("a.bin", data)])
            body = fake.bodies[0]
            assert data in body
            assert b'{"content": "x"}' in body

    asyncio.run(main())


def test_cancelling_a_queued_request_means_it_is_never_sent() -> None:
    headers = {"x-ratelimit-limit": "1", "x-ratelimit-remaining": "0", "x-ratelimit-reset-after": "0.3"}

    async def main() -> None:
        async with FakeDiscord(lambda _m, _p: (200, headers, OK)) as fake:
            http = HTTPClient(RestClient("t", base_url=fake.base_url))
            assert await http.raw(_route(1)) == OK
            queued = asyncio.create_task(http.raw(_route(1)))
            await asyncio.sleep(0.05)
            _ = queued.cancel()
            with pytest.raises(asyncio.CancelledError):
                await queued
            await asyncio.sleep(0.6)
            assert len(fake.requests) == 1, "a cancelled request still went out after the reset"
            assert await http.raw(_route(1)) == OK

    asyncio.run(main())


def test_one_client_serves_several_event_loops() -> None:
    server = ThreadingHTTPServer(("127.0.0.1", 0), _Ok)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        port = server.server_address[1]
        http = HTTPClient(RestClient("t", base_url=f"http://127.0.0.1:{port}/api/v10"))

        async def burst() -> list[bytes]:
            return await asyncio.gather(*(http.raw(_route(c)) for c in range(20)))

        for _ in range(3):
            assert asyncio.run(burst()) == [OK] * 20
    finally:
        server.shutdown()


class _Ok(BaseHTTPRequestHandler):
    protocol_version: str = "HTTP/1.1"

    def do_GET(self) -> None:
        self.send_response(200)
        self.send_header("Content-Length", str(len(OK)))
        self.end_headers()
        _ = self.wfile.write(OK)

    @override
    def log_message(self, format: str, *args: object) -> None:
        pass


def test_urgent_requests_overtake_queued_background_requests() -> None:
    async def main() -> None:
        async with FakeDiscord(lambda _m, _p: (200, {}, OK)) as fake:
            http = HTTPClient(RestClient("t", base_url=fake.base_url, global_per_second=2))
            finished: list[str] = []

            async def send(name: str, channel: int) -> None:
                _ = await http.raw(_route(channel))
                finished.append(name)

            await send("first", 1)
            await send("second", 2)
            background = [asyncio.create_task(send(f"background {i}", 10 + i)) for i in range(3)]
            await asyncio.sleep(0.05)
            with urgent():
                reply = asyncio.create_task(send("reply", 20))
            _ = await asyncio.gather(*background, reply)
            # Two slots free up together, so the reply races background 0 but beats the rest.
            assert finished.index("reply") < finished.index("background 1"), finished
            stats = http.stats()
            assert (stats.urgent_requests, stats.normal_requests) == (1, 5)
            assert (stats.urgent_queued, stats.normal_queued) == (0, 0)
            assert stats.normal_waited > stats.urgent_waited

    asyncio.run(main())


def test_a_raised_share_lets_queued_requests_go_at_once() -> None:
    async def main() -> None:
        async with FakeDiscord(lambda _m, _p: (200, {}, OK)) as fake:
            native = RestClient("t", base_url=fake.base_url, global_per_second=1)
            http = HTTPClient(native)
            _ = await http.raw(_route(1))
            queued = asyncio.create_task(http.raw(_route(2)))
            await asyncio.sleep(0.05)
            start = time.perf_counter()
            native.set_global_per_second(10)
            assert await queued == OK
            assert time.perf_counter() - start < 0.5, "waited out the old one-second window"
            assert http.stats().global_per_second == 10

    asyncio.run(main())
