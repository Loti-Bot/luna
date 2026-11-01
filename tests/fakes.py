from __future__ import annotations

import asyncio
from collections.abc import Callable
from dataclasses import dataclass, field
from typing import Self

from luna._native import Cache, RestClient
from luna.cache import CachePolicy
from luna.models import AllowedMentions, Message, User
from luna.rest import HTTPClient

type Reply = tuple[int, dict[str, str], bytes]


@dataclass
class FakeDiscord:
    """A loopback HTTP server that answers every request with ``handler(method, path)``."""

    handler: Callable[[str, str], Reply]
    requests: list[tuple[str, str, dict[str, str]]] = field(default_factory=list[tuple[str, str, dict[str, str]]])
    bodies: list[bytes] = field(default_factory=list[bytes])
    server: asyncio.Server | None = None

    @property
    def base_url(self) -> str:
        assert self.server is not None
        port: int = self.server.sockets[0].getsockname()[1]  # pyright: ignore[reportAny]
        return f"http://127.0.0.1:{port}/api/v10"

    async def _handle(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        while True:
            line = await reader.readline()
            if not line:
                break
            method, path, _ = line.decode().split(" ", 2)
            headers: dict[str, str] = {}
            while (h := await reader.readline()) not in {b"\r\n", b""}:
                k, v = h.decode().split(":", 1)
                headers[k.strip().lower()] = v.strip()
            length = int(headers.get("content-length", "0"))
            self.bodies.append(await reader.readexactly(length) if length else b"")
            self.requests.append((method, path, headers))
            status, extra, body = self.handler(method, path)
            head = f"HTTP/1.1 {status} X\r\nContent-Length: {len(body)}\r\nContent-Type: application/json\r\n"
            head += "".join(f"{k}: {v}\r\n" for k, v in extra.items())
            writer.write(head.encode() + b"\r\n" + body)
            await writer.drain()
        writer.close()

    async def __aenter__(self) -> Self:
        self.server = await asyncio.start_server(self._handle, "127.0.0.1", 0)
        return self

    async def __aexit__(self, *_: object) -> None:
        if self.server is not None:
            self.server.close()


class FakeBot:
    def __init__(self, base_url: str = "http://127.0.0.1:9/api/v10") -> None:
        self._rest: HTTPClient = HTTPClient(RestClient("token", base_url=base_url, max_retries=0))
        self._cache: Cache = Cache(CachePolicy().to_native())

    @property
    def rest(self) -> HTTPClient:
        return self._rest

    @property
    def cache(self) -> Cache:
        return self._cache

    @property
    def application_id(self) -> int:
        return 1

    @property
    def owner_ids(self) -> frozenset[int]:
        return frozenset({OWNER_ID})

    @property
    def allowed_mentions(self) -> AllowedMentions:
        return AllowedMentions.users_only()


OWNER_ID = 200000000000000002
AUTHOR = User(id=200000000000000001, username="author")


def message(content: str, *, mentions: list[User] | None = None) -> Message:
    return Message(
        id=300000000000000001,
        channel_id=400000000000000001,
        guild_id=500000000000000001,
        author=AUTHOR,
        content=content,
        mentions=mentions or [],
    )
