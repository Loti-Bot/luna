from __future__ import annotations

import asyncio
from urllib.parse import parse_qsl, urlsplit

import msgspec
import pytest

from luna._native import RestClient
from luna.errors import SearchIndexing, Unauthorized
from luna.models import (
    MemberAddPayload,
    MessagePayload,
    PartialEmoji,
    RoleTags,
    WebhookMessagePayload,
    data_uri,
)
from luna.rest import File, HTTPClient, MessageSearchQuery
from tests.fakes import FakeDiscord, Reply

MESSAGE = b'{"id": "1", "channel_id": "2", "author": {"id": "3"}}'


def _client(fake: FakeDiscord) -> HTTPClient:
    return HTTPClient(RestClient("Bot bot-token", base_url=fake.base_url, max_retries=0))


def _split(path: str) -> tuple[str, list[tuple[str, str]]]:
    parts = urlsplit(path)
    return parts.path, parse_qsl(parts.query)


def test_oauth2_client_sends_the_user_token_and_its_401_spares_the_bot() -> None:
    def handler(_method: str, path: str) -> Reply:
        if path.endswith("/connections"):
            return 401, {}, b'{"message": "401: Unauthorized", "code": 0}'
        return 200, {}, b'{"id": "7", "username": "bot"}'

    async def main() -> None:
        async with FakeDiscord(handler) as fake:
            http = _client(fake)
            user = http.oauth2("user-token")
            with pytest.raises(Unauthorized):
                _ = await user.get_connections()
            assert (await http.get_current_user()).id == 7, "a rejected user token must not halt the bot"
            (_, _, user_headers), (_, _, bot_headers) = fake.requests
            assert user_headers["authorization"] == "Bearer user-token"
            assert bot_headers["authorization"] == "Bot bot-token"
            assert not http.stats().token_rejected

    asyncio.run(main())


def test_oauth2_client_rejects_an_empty_token() -> None:
    http = HTTPClient(RestClient("t", base_url="http://127.0.0.1:9"))
    with pytest.raises(ValueError, match="empty"):
        _ = http.oauth2("  ")


def test_webhook_token_routes_never_carry_the_bot_token() -> None:
    async def main() -> None:
        async with FakeDiscord(lambda _method, _path: (200, {}, MESSAGE)) as fake:
            http = _client(fake)
            message = await http.execute_webhook(5, "hook/token", WebhookMessagePayload(content="hi"), thread_id=9)
            assert message is not None
            assert message.id == 1
            await http.execute_github_webhook(5, "tok", "push", b'{"ref": "main"}')
            (_, execute_path, execute_headers), (_, github_path, github_headers) = fake.requests
            path, params = _split(execute_path)
            assert path == "/api/v10/webhooks/5/hook%2Ftoken"
            assert params == [("wait", "true"), ("thread_id", "9")]
            assert "authorization" not in execute_headers
            assert github_path == "/api/v10/webhooks/5/tok/github"
            assert github_headers["x-github-event"] == "push"
            assert "authorization" not in github_headers
            assert fake.bodies[1] == b'{"ref": "main"}'

    asyncio.run(main())


def test_interaction_follow_ups_are_unauthenticated() -> None:
    async def main() -> None:
        async with FakeDiscord(lambda _method, _path: (204, {}, b"")) as fake:
            http = _client(fake)
            await http.delete_followup(1, "interaction-token", 2)
            await http.delete_original_response(1, "interaction-token")
            paths = [path for _, path, _ in fake.requests]
            assert paths == [
                "/api/v10/webhooks/1/interaction-token/messages/2",
                "/api/v10/webhooks/1/interaction-token/messages/@original",
            ]
            assert all("authorization" not in headers for _, _, headers in fake.requests)

    asyncio.run(main())


def test_sticker_upload_uses_named_form_fields() -> None:
    sticker = b'{"id": "4", "name": "wave", "format_type": 1}'

    async def main() -> None:
        async with FakeDiscord(lambda _method, _path: (200, {}, sticker)) as fake:
            http = _client(fake)
            png = File("wave.png", b"\x89PNG\r\n\x1a\nrest", "image/png")
            created = await http.create_guild_sticker(1, name="wave", tags="wave", file=png, description="hi")
            assert created.id == 4
            body = fake.bodies[0]
            assert b'name="name"\r\n\r\nwave' in body
            assert b'name="description"\r\n\r\nhi' in body
            assert b'name="file"; filename="wave.png"' in body
            assert b"payload_json" not in body

    asyncio.run(main())


def test_invite_target_users_round_trip_as_csv() -> None:
    def handler(method: str, _path: str) -> Reply:
        if method == "GET":
            return 200, {"content-type": "text/csv"}, b"user_id\r\n10\r\n20\r\n"
        return 204, {}, b""

    async def main() -> None:
        async with FakeDiscord(handler) as fake:
            http = _client(fake)
            await http.set_invite_target_users("abc", [10, 20])
            assert b"user_id\n10\n20\n" in fake.bodies[0]
            assert b'name="target_users_file"' in fake.bodies[0]
            assert await http.get_invite_target_users("abc") == [10, 20]

    asyncio.run(main())


def test_reaction_emoji_accepts_custom_emoji() -> None:
    async def main() -> None:
        async with FakeDiscord(lambda _method, _path: (204, {}, b"")) as fake:
            http = _client(fake)
            await http.delete_own_reaction(1, 2, PartialEmoji(id=99, name="blob"))
            assert fake.requests[0][1] == "/api/v10/channels/1/messages/2/reactions/blob%3A99/@me"

    asyncio.run(main())


def test_get_messages_rejects_two_anchors() -> None:
    http = HTTPClient(RestClient("t", base_url="http://127.0.0.1:9"))
    with pytest.raises(ValueError, match="mutually exclusive"):
        _ = asyncio.run(http.get_messages(1, before=2, after=3))


def test_message_search_repeats_list_filters_and_signals_indexing() -> None:
    indexing = b'{"message": "Index not yet available", "code": 110000, "retry_after": 2, "documents_indexed": 5}'

    async def main() -> None:
        async with FakeDiscord(lambda _method, _path: (202, {}, indexing)) as fake:
            http = _client(fake)
            search = MessageSearchQuery(content="hello world", author_id=[1, 2], pinned=False)
            with pytest.raises(SearchIndexing) as info:
                _ = await http.search_guild_messages(9, search)
            assert info.value.retry_after == 2
            path, params = _split(fake.requests[0][1])
            assert path == "/api/v10/guilds/9/messages/search"
            assert params == [("content", "hello world"), ("pinned", "false"), ("author_id", "1"), ("author_id", "2")]

    asyncio.run(main())


def test_add_member_returns_none_when_already_a_member() -> None:
    async def main() -> None:
        async with FakeDiscord(lambda _method, _path: (204, {}, b"")) as fake:
            http = _client(fake)
            assert await http.add_member(1, 2, MemberAddPayload(access_token="user")) is None
            assert msgspec.json.decode(fake.bodies[0]) == {"access_token": "user"}

    asyncio.run(main())


def test_edit_message_sends_only_set_fields() -> None:
    async def main() -> None:
        async with FakeDiscord(lambda _method, _path: (200, {}, MESSAGE)) as fake:
            http = _client(fake)
            _ = await http.edit_message(1, 2, MessagePayload(content="new"))
            assert msgspec.json.decode(fake.bodies[0]) == {"content": "new"}

    asyncio.run(main())


def test_role_tags_distinguish_null_from_absent() -> None:
    tags = msgspec.json.decode(b'{"premium_subscriber": null, "bot_id": "5"}', type=RoleTags, strict=False)
    assert tags.premium_subscriber
    assert not tags.guild_connections
    assert tags.bot_id == 5


def test_data_uri_detects_common_formats() -> None:
    assert data_uri(b"\x89PNG\r\n\x1a\n").startswith("data:image/png;base64,")
    assert data_uri(b"RIFF\x00\x00\x00\x00WEBPVP8 ").startswith("data:image/webp;base64,")
    assert data_uri(b"OggS").startswith("data:audio/ogg;base64,")
    with pytest.raises(ValueError, match="content_type"):
        _ = data_uri(b"plain text")
