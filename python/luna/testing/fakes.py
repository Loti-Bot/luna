"""Low-level fakes: a loopback HTTP server that stands in for Discord, and a minimal ``BotLike``."""

from __future__ import annotations

import asyncio
from collections.abc import Callable
from dataclasses import dataclass, field
from types import CoroutineType
from typing import Self

from luna._native import Cache, RestClient
from luna.cache import CachePolicy
from luna.models import AllowedMentions
from luna.rest import HTTPClient
from luna.runtime.config import RestConfig
from luna.testing.factories import OWNER_ID

__all__ = ("FakeBot", "FakeDiscord", "Reply", "not_found")

type Reply = tuple[int, dict[str, str], bytes]
"""Status, extra headers and body of a fake response."""

_API_PREFIX = "/api/v10"
_OWNERS = frozenset({OWNER_ID})


def not_found(method: str, path: str) -> Reply:
    """The default answer: 404 with a body that names the unhandled route."""
    body = f'{{"message": "luna.testing has no fake for {method} {path}", "code": 0}}'
    return 404, {}, body.encode()


async def _read_headers(reader: asyncio.StreamReader) -> dict[str, str]:
    headers: dict[str, str] = {}
    while (line := await reader.readline()) not in {b"\r\n", b""}:
        name, value = line.decode().split(":", 1)
        headers[name.strip().lower()] = value.strip()
    return headers


@dataclass
class FakeDiscord:
    """A loopback HTTP server that answers every request with :meth:`respond`.

    By default :meth:`respond` calls ``handler(method, path)``; subclasses override it to see the
    body too. Every request is kept in :attr:`requests` and :attr:`bodies`, in arrival order.
    It is a real server, so requests go through Luna's whole REST stack instead of a mocked method.
    """

    handler: Callable[[str, str], Reply] = not_found
    requests: list[tuple[str, str, dict[str, str]]] = field(default_factory=list[tuple[str, str, dict[str, str]]])
    bodies: list[bytes] = field(default_factory=list[bytes])
    server: asyncio.Server | None = None

    @property
    def base_url(self) -> str:
        if self.server is None:
            raise RuntimeError("FakeDiscord is not running; use it as an async context manager")
        port: int = self.server.sockets[0].getsockname()[1]  # pyright: ignore[reportAny]
        return f"http://127.0.0.1:{port}{_API_PREFIX}"

    @property
    def rest_config(self) -> RestConfig:
        """A ``RestConfig`` for ``Bot(rest=...)`` that sends everything here and never retries."""
        return RestConfig(base_url=self.base_url, max_retries=0)

    def respond(self, method: str, path: str, headers: dict[str, str], body: bytes) -> Reply:
        """Answers one request. ``path`` is as sent, including ``/api/v10`` and the query string."""
        del headers, body
        return self.handler(method, path)

    async def _handle(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        # One task per keep-alive connection; it serves requests until the client hangs up.
        while request_line := await reader.readline():
            method, path, _ = request_line.decode().split(" ", 2)
            headers = await _read_headers(reader)
            length = int(headers.get("content-length", "0"))
            body = await reader.readexactly(length) if length else b""
            self.bodies.append(body)
            self.requests.append((method, path, headers))

            status, extra_headers, reply = self.respond(method, path, headers, body)
            head = f"HTTP/1.1 {status} X\r\nContent-Length: {len(reply)}\r\nContent-Type: application/json\r\n"
            head += "".join(f"{name}: {value}\r\n" for name, value in extra_headers.items())
            writer.write(head.encode() + b"\r\n" + reply)
            await writer.drain()

        writer.close()

    def owns(self, task: asyncio.Task[object]) -> bool:
        """Whether ``task`` is one of this server's connection handlers, which never finish on their own."""
        coro = task.get_coro()
        return isinstance(coro, CoroutineType) and coro.cr_code is FakeDiscord._handle.__code__

    async def __aenter__(self) -> Self:
        self.server = await asyncio.start_server(self._handle, "127.0.0.1", 0)
        return self

    async def __aexit__(self, *_: object) -> None:
        if self.server is not None:
            self.server.close()


class FakeBot:
    """The smallest ``BotLike``: a REST client, a cache and fixed identity, with no gateway or tree.

    Enough to build a :class:`~luna.commands.Context` or dispatch a view by hand. To run commands
    end to end, use :class:`~luna.testing.BotHarness` with a real :class:`~luna.Bot` instead.
    """

    def __init__(
        self,
        base_url: str = "http://127.0.0.1:9/api/v10",
        *,
        application_id: int = 1,
        owner_ids: frozenset[int] = _OWNERS,
    ) -> None:
        self._rest: HTTPClient = HTTPClient(RestClient("token", base_url=base_url, max_retries=0))
        self._cache: Cache = Cache(CachePolicy().to_native())
        self._application_id: int = application_id
        self._owner_ids: frozenset[int] = owner_ids

    @property
    def rest(self) -> HTTPClient:
        return self._rest

    @property
    def cache(self) -> Cache:
        return self._cache

    @property
    def application_id(self) -> int:
        return self._application_id

    @property
    def owner_ids(self) -> frozenset[int]:
        return self._owner_ids

    @property
    def allowed_mentions(self) -> AllowedMentions:
        return AllowedMentions.users_only()
