"""Every REST endpoint method, called with sample arguments built from its signature.

test_rest_endpoints.py checks specific routes in detail. This sweep checks properties that
must hold for all of them, so a new or edited endpoint cannot quietly break one:

- the route template is filled completely and the request reaches Discord;
- a ``reason`` argument is sent as the audit log header;
- routes carrying a webhook or interaction token never send the bot token.
"""

from __future__ import annotations

import asyncio
import contextlib
import inspect
import re
import typing
from collections.abc import Awaitable, Callable, Iterable, Mapping, Sequence
from datetime import UTC, datetime

import msgspec

from luna._introspect import alias_value, literal_values, union_members
from luna._native import RestClient
from luna.rest import File, HTTPClient
from tests.fakes import FakeDiscord

_TOKEN = "sample-token"  # noqa: S105 - a placeholder that marks token routes in request paths
_TOKEN_ROUTE = re.compile(rf"^/api/v10/(webhooks|interactions)/\d+/{_TOKEN}(/|\?|$)")
_SCALARS: dict[object, object] = {
    int: 1,
    str: "sample",
    bool: True,
    float: 1.0,
    bytes: b"sample",
    datetime: datetime(2030, 1, 1, tzinfo=UTC),
    File: File("a.png", b"\x89PNG\r\n\x1a\n", "image/png"),
}
_EMPTY: dict[object, object] = {list: [], Sequence: [], Iterable: [], Mapping: {}, dict: {}}


class Unsupported(LookupError):
    """No sample value can be built for this annotation."""


def _origin(tp: object) -> object:
    origin: object = typing.get_origin(tp)
    return origin


def _inner(tp: object) -> object | None:
    """The type inside ``T | None`` or a ``type`` alias, or None for anything else."""
    if (members := union_members(tp)) is not None:
        return next(m for m in members if m is not type(None))
    return alias_value(tp)


def sample(tp: object, name: str = "") -> object:
    while (inner := _inner(tp)) is not None:
        tp = inner
    if tp is str and "token" in name:
        return _TOKEN
    if tp in _SCALARS:
        return _SCALARS[tp]
    if (values := literal_values(tp)) is not None:
        return values[0]
    if _origin(tp) in _EMPTY:
        return _EMPTY[_origin(tp)]
    return _build(tp)


def _required_fields(cls: type) -> list[str]:
    if issubclass(cls, msgspec.Struct):
        return [f.name for f in msgspec.structs.fields(cls) if f.required]
    # The other argument classes (query dataclasses) have only optional fields.
    return []


def _build(tp: object) -> object:
    if not isinstance(tp, type):
        raise Unsupported(tp)
    hints: dict[str, object] = typing.get_type_hints(tp)
    built: object = tp(**{name: sample(hints[name], name) for name in _required_fields(tp)})  # pyright: ignore[reportAny] - any argument class
    return built


type Endpoint = Callable[..., Awaitable[object]]


def endpoints() -> list[tuple[str, inspect.Signature, dict[str, object]]]:
    found: list[tuple[str, inspect.Signature, dict[str, object]]] = []
    for name, fn in inspect.getmembers(HTTPClient, inspect.iscoroutinefunction):
        if name.startswith("_") or name in {"request", "raw"}:
            continue
        found.append((name, inspect.signature(fn), typing.get_type_hints(fn)))
    return found


def _has_no_default(parameter: inspect.Parameter) -> bool:
    default: object = parameter.default  # pyright: ignore[reportAny] - a default can be any value
    return default is inspect.Parameter.empty


def arguments(signature: inspect.Signature, hints: dict[str, object]) -> dict[str, object]:
    args: dict[str, object] = {}
    for p in list(signature.parameters.values())[1:]:
        if p.name == "reason":
            args[p.name] = "audit"
        elif _has_no_default(p):
            args[p.name] = sample(hints[p.name], p.name)
    return args


def test_every_endpoint_fills_its_route_and_forwards_reason_and_credentials() -> None:
    problems: list[str] = []
    called = 0

    async def main() -> None:
        nonlocal called
        async with FakeDiscord(lambda _m, _p: (200, {}, b"{}")) as fake:
            http = HTTPClient(RestClient("Bot bot-token", base_url=fake.base_url, max_retries=0))
            for name, signature, hints in endpoints():
                args = arguments(signature, hints)
                method = typing.cast("Endpoint", getattr(http, name))
                before = len(fake.requests)
                # The fake answers {} to everything, which most models reject; only the request matters.
                with contextlib.suppress(msgspec.ValidationError, msgspec.DecodeError, ValueError):
                    _ = await method(**args)
                sent = fake.requests[before:]
                if not sent:
                    problems.append(f"{name}: sent no request")
                    continue
                called += 1
                for _, path, headers in sent:
                    if "{" in path or "}" in path:
                        problems.append(f"{name}: unfilled route {path}")
                    if "reason" in args and headers.get("x-audit-log-reason") != "audit":
                        problems.append(f"{name}: reason not sent")
                    if _TOKEN_ROUTE.match(path) and "authorization" in headers:
                        problems.append(f"{name}: bot token sent on token route {path}")

    asyncio.run(main())
    assert problems == []
    assert called == len(endpoints()), "every public endpoint method was exercised"
    assert called > 200
