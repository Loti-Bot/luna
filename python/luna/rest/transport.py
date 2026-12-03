"""The request path shared by every endpoint group.

Each module in :mod:`luna.rest.endpoints` subclasses :class:`Transport` with the routes of one
Discord resource; :class:`~luna.rest.HTTPClient` and :class:`~luna.rest.OAuth2Client` combine them.
"""

from __future__ import annotations

from collections import Counter
from collections.abc import Callable, Mapping, Sequence
from datetime import datetime

import msgspec

from luna._native import RestClient, RestResponse, RestStats
from luna.errors import http_error
from luna.rest.route import File, Route
from luna.rest.urgency import is_urgent

__all__ = ("Transport", "decoder", "query")

type QueryValue = str | int | bool | datetime | None

_encoder = msgspec.json.Encoder()


def decoder[T](kind: type[T]) -> msgspec.json.Decoder[T]:
    return msgspec.json.Decoder(kind, strict=False)


def query(**values: QueryValue) -> list[tuple[str, str]]:
    """Builds a query string, leaving out ``None``. Booleans are sent as ``true``/``false``."""
    pairs: list[tuple[str, str]] = []
    for name, value in values.items():
        match value:
            case None:
                continue
            case bool():
                pairs.append((name, "true" if value else "false"))
            case datetime():
                pairs.append((name, value.isoformat()))
            case _:
                pairs.append((name, str(value)))
    return pairs


class Transport:
    __slots__: tuple[str, ...] = ("_bearer", "_failures", "_native", "rewrite")

    _native: RestClient
    _bearer: str | None
    _failures: Counter[tuple[str, int]]
    rewrite: Callable[[Route, bytes], bytes] | None
    """Given each request's route and encoded JSON body as it is about to be sent, returns the body to send.

    A bot sets this to change what it says in one place, such as wording it in the reader's language.
    """

    def __init__(self, native: RestClient, *, bearer: str | None = None) -> None:
        self._native = native
        self._bearer = bearer
        self._failures = Counter()
        self.rewrite = None

    @property
    def native(self) -> RestClient:
        return self._native

    def stats(self) -> RestStats:
        return self._native.stats()

    def take_failures(self) -> Counter[tuple[str, int]]:
        """Responses outside 2xx since the last call, by ``"METHOD /template"`` and status.

        The native counters only say how many requests failed; this says which routes did.
        """
        taken, self._failures = self._failures, Counter()
        return taken

    async def request(
        self,
        route: Route,
        *,
        json: msgspec.Struct | Sequence[msgspec.Struct] | bytes | None = None,
        query: Sequence[tuple[str, str]] = (),
        form: Sequence[tuple[str, str]] = (),
        files: Sequence[File] | Mapping[str, File] = (),
        reason: str | None = None,
        authenticated: bool = True,
        headers: Sequence[tuple[str, str]] = (),
    ) -> RestResponse:
        """Sends a request and returns a 2xx response; raises otherwise.

        ``json`` may be pre-encoded bytes. A sequence of ``files`` is sent as ``files[n]``, a
        mapping under its own field names. ``authenticated=False`` sends no credential at all,
        for routes that carry a token in the path.
        """
        body = json if isinstance(json, bytes) or json is None else _encoder.encode(json)
        if body and self.rewrite:
            body = self.rewrite(route, body)
        attachments: list[tuple[str, str, bytes, str | None]] = []
        if files:
            named = files.items() if isinstance(files, Mapping) else ((f"files[{i}]", f) for i, f in enumerate(files))
            attachments = [(field, f.filename, f.data, f.content_type) for field, f in named]
        response = await self._native.request(
            route.method,
            route.template,
            route.params,
            query=query,
            json=body,
            form=form,
            files=attachments,
            reason=reason,
            authenticated=authenticated,
            bearer=self._bearer if authenticated else None,
            headers=headers,
            urgent=is_urgent(),
        )
        if 200 <= response.status < 300:  # noqa: PLR2004
            return response
        key = f"{route.method} {route.template}"
        self._failures[key, response.status] += 1
        raise http_error(
            response.status,
            response.body,
            response.retry_after,
            route=key,
            request_id=response.request_id,
        )

    async def raw(
        self,
        route: Route,
        *,
        json: msgspec.Struct | Sequence[msgspec.Struct] | bytes | None = None,
        query: Sequence[tuple[str, str]] = (),
        form: Sequence[tuple[str, str]] = (),
        files: Sequence[File] | Mapping[str, File] = (),
        reason: str | None = None,
        authenticated: bool = True,
        headers: Sequence[tuple[str, str]] = (),
    ) -> bytes:
        """Like :meth:`request`, returning only the body."""
        response = await self.request(
            route,
            json=json,
            query=query,
            form=form,
            files=files,
            reason=reason,
            authenticated=authenticated,
            headers=headers,
        )
        return response.body
