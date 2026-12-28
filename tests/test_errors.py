from __future__ import annotations

import asyncio

import pytest

from luna._native import RestClient
from luna.errors import DeadWebhook, Forbidden, HTTPException, NotFound, RateLimited, RequestsHalted
from luna.rest import HTTPClient, Route
from tests.fakes import FakeDiscord, Reply


def test_forbidden_carries_code_status_route_and_request_id() -> None:
    def handler(_method: str, _path: str) -> Reply:
        return 403, {"cf-ray": "8f1e2d-LHR"}, b'{"code": 50013, "message": "Missing Permissions"}'

    async def main() -> Forbidden:
        async with FakeDiscord(handler) as fake:
            http = HTTPClient(RestClient("t", base_url=fake.base_url, max_retries=0))
            with pytest.raises(Forbidden) as info:
                _ = await http.raw(Route.of("POST", "/channels/{channel_id}/messages", channel_id=123))
            return info.value

    error = asyncio.run(main())
    assert error.status == 403
    assert error.code == 50013
    assert error.text == "Missing Permissions"
    assert error.route == "POST /channels/{channel_id}/messages", "the route is the template, never the IDs"
    assert error.request_id == "8f1e2d-LHR"
    assert (
        str(error) == "POST /channels/{channel_id}/messages: 403 (code 50013): Missing Permissions [request 8f1e2d-LHR]"
    )


def test_rate_limited_carries_retry_after_scope_and_request_id() -> None:
    def handler(_method: str, _path: str) -> Reply:
        headers = {"retry-after": "2", "x-request-id": "req-42", "cf-ray": "ignored"}
        return (
            429,
            headers,
            b'{"retry_after": 1.5, "global": true, "code": 0, "message": "You are being rate limited."}',
        )

    async def main() -> RateLimited:
        async with FakeDiscord(handler) as fake:
            http = HTTPClient(RestClient("t", base_url=fake.base_url, max_retries=0))
            with pytest.raises(RateLimited) as info:
                _ = await http.raw(Route.of("GET", "/users/@me"))
            return info.value

    error = asyncio.run(main())
    assert error.status == 429
    assert error.retry_after == 1.5
    assert error.is_global
    assert error.route == "GET /users/@me"
    assert error.request_id == "req-42", "x-request-id wins over cf-ray"


def test_errors_built_without_a_response_have_empty_context() -> None:
    error = HTTPException(500, b"not json")
    assert (error.route, error.request_id, error.code) == (None, None, 0)
    assert str(error) == "500 (code 0): not json"


def test_native_rest_errors_carry_the_route() -> None:
    async def main() -> None:
        async with FakeDiscord(
            lambda _method, _path: (404, {}, b'{"code": 10015, "message": "Unknown Webhook"}')
        ) as fake:
            http = HTTPClient(
                RestClient("t", base_url=fake.base_url, max_retries=0, invalid_limit=10, invalid_halt_ratio=0.1)
            )
            route = Route.of("POST", "/webhooks/{webhook_id}/{webhook_token}", webhook_id=77, webhook_token="abc")
            with pytest.raises(NotFound):
                _ = await http.raw(route, authenticated=False)
            with pytest.raises(DeadWebhook) as dead:
                _ = await http.raw(route, authenticated=False)
            assert dead.value.webhook_id == 77
            assert dead.value.route == "POST /webhooks/{webhook_id}/{webhook_token}"

    asyncio.run(main())

    async def halted() -> None:
        async with FakeDiscord(lambda _method, _path: (403, {}, b"{}")) as fake:
            http = HTTPClient(
                RestClient("t", base_url=fake.base_url, max_retries=0, invalid_limit=2, invalid_halt_ratio=0.5)
            )
            with pytest.raises(Forbidden):
                _ = await http.raw(Route.of("GET", "/x"))
            with pytest.raises(RequestsHalted) as info:
                _ = await http.raw(Route.of("GET", "/guilds/{guild_id}", guild_id=1))
            assert info.value.route == "GET /guilds/{guild_id}"
            assert info.value.retry_after > 0

    asyncio.run(halted())


def test_native_error_attributes_default_to_none() -> None:
    assert RequestsHalted("x").route is None
    assert DeadWebhook("x").webhook_id is None
