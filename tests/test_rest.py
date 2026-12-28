from __future__ import annotations

import asyncio

import pytest

from luna._native import InvalidRoute, RestClient, TokenRejected
from luna.errors import DeadWebhook, Forbidden, NotFound, RateLimited, RequestsHalted
from luna.rest import HTTPClient, Route
from tests.fakes import FakeDiscord, Reply


def test_counts_invalid_requests_and_ignores_shared_scope() -> None:
    def handler(_method: str, path: str) -> Reply:
        if path.endswith("/forbidden"):
            return 403, {}, b'{"code": 50013, "message": "Missing Permissions"}'
        return 429, {"x-ratelimit-scope": "shared", "retry-after": "0"}, b'{"retry_after": 0, "global": false}'

    async def main() -> None:
        async with FakeDiscord(handler) as fake:
            http = HTTPClient(RestClient("t", base_url=fake.base_url, max_retries=0))
            for _ in range(3):
                with pytest.raises(Forbidden) as info:
                    _ = await http.raw(Route.of("GET", "/forbidden"))
                assert info.value.code == 50013
            with pytest.raises(RateLimited):
                _ = await http.raw(Route.of("GET", "/shared"))
            stats = http.stats()
            assert stats.invalid_forbidden == 3
            assert stats.invalid_too_many_requests == 0
            assert stats.shared_rate_limited == 1

    asyncio.run(main())


def test_halts_before_the_ban_threshold() -> None:
    async def main() -> None:
        async with FakeDiscord(lambda _method, _path: (403, {}, b"{}")) as fake:
            http = HTTPClient(
                RestClient("t", base_url=fake.base_url, max_retries=0, invalid_limit=10, invalid_halt_ratio=0.5)
            )
            for _ in range(5):
                with pytest.raises(Forbidden):
                    _ = await http.raw(Route.of("GET", "/x"))
            sent = len(fake.requests)
            with pytest.raises(RequestsHalted):
                _ = await http.raw(Route.of("GET", "/x"))
            assert len(fake.requests) == sent, "a halted request must not reach Discord"

    asyncio.run(main())


def test_unauthorized_disables_authenticated_requests() -> None:
    async def main() -> None:
        async with FakeDiscord(
            lambda _method, _path: (401, {}, b'{"message": "401: Unauthorized", "code": 0}')
        ) as fake:
            http = HTTPClient(RestClient("t", base_url=fake.base_url, max_retries=0))
            with pytest.raises(Exception, match="401"):
                _ = await http.raw(Route.of("GET", "/users/@me"))
            with pytest.raises(TokenRejected):
                _ = await http.raw(Route.of("GET", "/users/@me"))
            assert len(fake.requests) == 1

    asyncio.run(main())


def test_deleted_webhook_is_not_retried() -> None:
    async def main() -> None:
        async with FakeDiscord(
            lambda _method, _path: (404, {}, b'{"code": 10015, "message": "Unknown Webhook"}')
        ) as fake:
            http = HTTPClient(RestClient("t", base_url=fake.base_url, max_retries=0))
            route = Route.of("POST", "/webhooks/{webhook_id}/{webhook_token}", webhook_id=123, webhook_token="abc")
            with pytest.raises(NotFound):
                _ = await http.raw(route, authenticated=False)
            with pytest.raises(DeadWebhook):
                _ = await http.raw(route, authenticated=False)
            assert len(fake.requests) == 1

    asyncio.run(main())


def test_rate_limit_retry_waits_and_succeeds() -> None:
    calls = 0

    def handler(_method: str, _path: str) -> Reply:
        nonlocal calls
        calls += 1
        if calls == 1:
            return 429, {"x-ratelimit-scope": "user"}, b'{"retry_after": 0.05, "global": false}'
        return (
            200,
            {"x-ratelimit-limit": "5", "x-ratelimit-remaining": "4", "x-ratelimit-reset-after": "1"},
            b'{"ok": true}',
        )

    async def main() -> None:
        async with FakeDiscord(handler) as fake:
            http = HTTPClient(RestClient("t", base_url=fake.base_url, max_retries=2))
            assert await http.raw(Route.of("GET", "/x")) == b'{"ok": true}'
            assert http.stats().invalid_too_many_requests == 1

    asyncio.run(main())


def test_sends_token_audit_reason_and_encoded_params() -> None:
    async def main() -> None:
        async with FakeDiscord(lambda _method, _path: (204, {}, b"")) as fake:
            http = HTTPClient(RestClient("Bot secret", base_url=fake.base_url))
            route = Route.of(
                "PUT",
                "/channels/{channel_id}/messages/{message_id}/reactions/{emoji}/@me",
                channel_id=1,
                message_id=2,
                emoji="a/b",
            )
            _ = await http.raw(route, reason="spam\r\nX-Injected: 1")
            method, path, headers = fake.requests[0]
            assert method == "PUT"
            assert path == "/api/v10/channels/1/messages/2/reactions/a%2Fb/@me"
            assert headers["authorization"] == "Bot secret"
            assert "x-injected" not in headers
            assert headers["x-audit-log-reason"] == "spam%0D%0AX-Injected%3A%201"

    asyncio.run(main())


def test_route_rejects_dot_segments() -> None:
    client = RestClient("t", base_url="http://127.0.0.1:9")
    with pytest.raises(InvalidRoute):
        _ = client.request("GET", "/channels/{channel_id}", [("channel_id", "..")])


def test_plain_http_is_refused_off_loopback() -> None:
    with pytest.raises(ValueError, match="https"):
        _ = RestClient("t", base_url="http://discord.com/api/v10")
