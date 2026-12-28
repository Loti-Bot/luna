from __future__ import annotations

import asyncio
import contextlib
from datetime import UTC, datetime

import msgspec
import pytest

from luna._native import RestClient
from luna.errors import BadRequest, DiscordServerError, HTTPException, RateLimited
from luna.rest import File, Route
from luna.rest.transport import Transport, decoder, query
from tests.fakes import FakeDiscord, Reply


class Body(msgspec.Struct):
    name: str


def test_query_skips_none_and_spells_booleans_and_dates_the_way_discord_reads_them() -> None:
    when = datetime(2026, 1, 2, 3, 4, 5, tzinfo=UTC)
    assert query(limit=50, before=None, with_counts=True, archived=False, after=when, q="a b") == [
        ("limit", "50"),
        ("with_counts", "true"),
        ("archived", "false"),
        ("after", "2026-01-02T03:04:05+00:00"),
        ("q", "a b"),
    ]


def test_decoder_is_lax_so_string_snowflakes_become_ints() -> None:
    class Thing(msgspec.Struct):
        id: int

    assert decoder(Thing).decode(b'{"id": "123", "extra": 1}') == Thing(id=123)


def test_route_of_stringifies_params_in_order() -> None:
    route = Route.of("GET", "/guilds/{guild_id}/members/{user_id}", guild_id=1, user_id="2")
    assert route.params == (("guild_id", "1"), ("user_id", "2"))
    assert Route("GET", "/gateway").params == ()


async def _round_trip(
    reply: Reply,
    *,
    bearer: str | None = None,
    json: Body | list[Body] | bytes | None = None,
    files: list[File] | dict[str, File] | None = None,
    authenticated: bool = True,
) -> tuple[FakeDiscord, bytes | Exception]:
    async with FakeDiscord(lambda _method, _path: reply) as fake:
        transport = Transport(RestClient("Bot token", base_url=fake.base_url, max_retries=0), bearer=bearer)
        try:
            result: bytes | Exception = await transport.raw(
                Route.of("POST", "/x"), json=json, files=files or (), authenticated=authenticated
            )
        except Exception as error:  # noqa: BLE001 - the caller asserts on the error type
            result = error
        return fake, result


def test_struct_and_list_bodies_are_encoded_and_bytes_pass_through() -> None:
    async def main() -> list[bytes]:
        bodies: list[bytes] = []
        for json in (Body(name="a"), [Body(name="a"), Body(name="b")], b'{"raw":1}'):
            fake, result = await _round_trip((200, {}, b"ok"), json=json)
            assert result == b"ok"
            assert fake.requests[0][2]["content-type"] == "application/json"
            bodies.append(fake.bodies[0])
        return bodies

    assert asyncio.run(main()) == [b'{"name":"a"}', b'[{"name":"a"},{"name":"b"}]', b'{"raw":1}']


def test_file_sequences_are_numbered_and_mappings_keep_their_field_names() -> None:
    async def main() -> tuple[bytes, bytes]:
        numbered, _ = await _round_trip((200, {}, b""), files=[File("a.txt", b"A"), File("b.png", b"B", "image/png")])
        named, _ = await _round_trip((200, {}, b""), files={"file": File("c.txt", b"C")})
        return numbered.bodies[0], named.bodies[0]

    numbered, named = asyncio.run(main())
    assert b'name="files[0]"; filename="a.txt"' in numbered
    assert b'name="files[1]"; filename="b.png"' in numbered
    assert b"image/png" in numbered
    assert b'name="file"; filename="c.txt"' in named


def test_bearer_is_sent_only_on_authenticated_requests() -> None:
    async def main() -> tuple[dict[str, str], dict[str, str]]:
        authed, _ = await _round_trip((200, {}, b""), bearer="oauth")
        anonymous, _ = await _round_trip((200, {}, b""), bearer="oauth", authenticated=False)
        return authed.requests[0][2], anonymous.requests[0][2]

    authed, anonymous = asyncio.run(main())
    assert authed["authorization"] == "Bearer oauth"
    assert "authorization" not in anonymous


def test_non_2xx_statuses_map_to_typed_errors() -> None:
    async def main() -> list[bytes | Exception]:
        replies: list[Reply] = [
            (400, {}, b'{"code": 50035, "message": "Invalid Form Body", "errors": {"name": {"_errors": []}}}'),
            (502, {}, b"<html>Bad Gateway</html>"),
            (418, {}, b"{}"),
            (304, {}, b""),
        ]
        return [(await _round_trip(reply))[1] for reply in replies]

    bad, server, teapot, not_modified = asyncio.run(main())
    assert isinstance(bad, BadRequest)
    assert (bad.status, bad.code, bad.text) == (400, 50035, "Invalid Form Body")
    assert bad.errors == '{"name":{"_errors":[]}}'
    assert isinstance(server, DiscordServerError)
    assert server.text == "<html>Bad Gateway</html>", "a non-JSON body becomes the message"
    assert type(teapot) is HTTPException
    assert type(not_modified) is HTTPException, "only 2xx counts as success"


def test_rate_limited_carries_retry_after() -> None:
    async def main() -> bytes | Exception:
        reply: Reply = (429, {"x-ratelimit-scope": "user", "retry-after": "7"}, b'{"retry_after": 7, "global": false}')
        return (await _round_trip(reply))[1]

    error = asyncio.run(main())
    assert isinstance(error, RateLimited)
    assert error.retry_after == pytest.approx(7.0)


def test_failed_responses_are_counted_by_route_and_status() -> None:
    async def main() -> tuple[dict[tuple[str, int], int], dict[tuple[str, int], int]]:
        async with FakeDiscord(
            lambda _method, _path: (403, {}, b'{"code": 50013, "message": "Missing Permissions"}')
        ) as fake:
            transport = Transport(RestClient("Bot token", base_url=fake.base_url, max_retries=0))
            for guild_id in (1, 2):
                with contextlib.suppress(Exception):
                    _ = await transport.raw(Route.of("GET", "/guilds/{guild_id}/vanity-url", guild_id=guild_id))
            return dict(transport.take_failures()), dict(transport.take_failures())

    first, second = asyncio.run(main())
    assert first == {("GET /guilds/{guild_id}/vanity-url", 403): 2}
    assert second == {}


def test_rewrite_is_given_each_body_as_it_leaves() -> None:
    async def main() -> tuple[list[tuple[str, bytes]], list[bytes]]:
        seen: list[tuple[str, bytes]] = []

        def loud(route: Route, body: bytes) -> bytes:
            seen.append((route.template, body))
            return body.upper()

        async with FakeDiscord(lambda _method, _path: (200, {}, b"ok")) as fake:
            transport = Transport(RestClient("Bot token", base_url=fake.base_url, max_retries=0))
            assert transport.rewrite is None
            transport.rewrite = loud
            _ = await transport.raw(Route.of("POST", "/x"), json=Body(name="a"))
            _ = await transport.raw(Route.of("GET", "/x"))
            return seen, fake.bodies

    seen, sent = asyncio.run(main())
    assert seen == [("/x", b'{"name":"a"}')], "a request with no body has nothing to rewrite"
    assert sent[0] == b'{"NAME":"A"}'
