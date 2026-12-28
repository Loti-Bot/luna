from __future__ import annotations

from pathlib import Path

from scripts.check_docs import normalize_path, read_endpoints, read_implementations


def test_normalize_path_ignores_placeholder_names() -> None:
    assert normalize_path(r"/channels/\{channel.id\}/messages/{message_id}/") == "/channels/{}/messages/{}"


def test_read_endpoints_extracts_method_and_linked_path(tmp_path: Path) -> None:
    docs = tmp_path / "developers" / "resources"
    docs.mkdir(parents=True)
    source = docs / "channel.mdx"
    _ = source.write_text(
        '<Route method="GET">/channels/[\\{channel.id\\}](/developers/resources/channel)</Route>',
        encoding="utf-8",
    )

    endpoints, excluded = read_endpoints(tmp_path / "developers")

    assert [(endpoint.method, endpoint.path) for endpoint in endpoints] == [("GET", "/channels/{}")]
    assert excluded == 0


def test_read_endpoints_excludes_deprecated_and_disabled_routes(tmp_path: Path) -> None:
    source = tmp_path / "developers" / "resources" / "channel.mdx"
    source.parent.mkdir(parents=True)
    _ = source.write_text(
        """
## Get Current Channel
<Route method="GET">/channels/{channel.id}</Route>

  #### Deprecated Endpoints
<Route method="GET">/channels/{channel.id}/pins</Route>

## Batch Edit Permissions
<Route method="PUT">/applications/{application.id}/commands/permissions</Route>
<Danger>This endpoint has been disabled.</Danger>
""",
        encoding="utf-8",
    )

    endpoints, excluded = read_endpoints(tmp_path / "developers")

    assert [(endpoint.method, endpoint.path) for endpoint in endpoints] == [("GET", "/channels/{}")]
    assert excluded == 2


def test_read_implementations_resolves_literal_and_helper_methods(tmp_path: Path) -> None:
    source = tmp_path / "client.py"
    _ = source.write_text(
        """
class HTTPClient:
    async def get_channel(self, channel_id: int) -> None:
        await self.raw(Route.of("GET", "/channels/{channel_id}"))

    async def get_commands(self, app_id: int) -> None:
        await self.raw(commands_route("GET", app_id))

    async def replace_commands(self, app_id: int) -> None:
        await self.raw(commands_route("PUT", app_id))

def commands_route(method: str, app_id: int) -> Route:
    return Route.of(method, "/applications/{application_id}/commands")
""",
        encoding="utf-8",
    )

    implementations = read_implementations(tmp_path)

    assert ("GET", "/channels/{}") in implementations
    assert ("GET", "/applications/{}/commands") in implementations
    assert ("PUT", "/applications/{}/commands") in implementations


def test_every_documented_endpoint_has_a_typed_wrapper() -> None:
    endpoints, _ = read_endpoints(Path("docs/_discord-api-docs/developers"))
    implementations = read_implementations(Path("python/luna"))

    missing = [
        f"{endpoint.method} {endpoint.path}"
        for endpoint in endpoints
        if (endpoint.method, endpoint.path) not in implementations
    ]

    assert endpoints
    assert missing == []
