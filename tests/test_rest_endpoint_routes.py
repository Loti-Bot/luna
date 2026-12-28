"""Properties every REST endpoint method must hold, checked with sample arguments from its signature."""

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


def _origin(annotation: object) -> object:
    origin: object = typing.get_origin(annotation)
    return origin


def _inner(annotation: object) -> object | None:
    """The type inside ``T | None`` or a ``type`` alias, or None for anything else."""
    if (members := union_members(annotation)) is not None:
        return next(member for member in members if member is not type(None))
    return alias_value(annotation)


def sample(annotation: object, name: str = "") -> object:
    while (inner := _inner(annotation)) is not None:
        annotation = inner
    if annotation is str and "token" in name:
        return _TOKEN
    if annotation in _SCALARS:
        return _SCALARS[annotation]
    if (values := literal_values(annotation)) is not None:
        return values[0]
    if _origin(annotation) in _EMPTY:
        return _EMPTY[_origin(annotation)]
    return _build(annotation)


def _required_fields(cls: type) -> list[str]:
    if issubclass(cls, msgspec.Struct):
        return [field.name for field in msgspec.structs.fields(cls) if field.required]
    # The other argument classes (query dataclasses) have only optional fields.
    return []


def _build(annotation: object) -> object:
    if not isinstance(annotation, type):
        raise Unsupported(annotation)
    hints: dict[str, object] = typing.get_type_hints(annotation)
    built: object = annotation(**{name: sample(hints[name], name) for name in _required_fields(annotation)})  # pyright: ignore[reportAny] - any argument class
    return built


type Endpoint = Callable[..., Awaitable[object]]


def endpoints() -> list[tuple[str, inspect.Signature, dict[str, object]]]:
    found: list[tuple[str, inspect.Signature, dict[str, object]]] = []
    for name, method in inspect.getmembers(HTTPClient, inspect.iscoroutinefunction):
        if name.startswith("_") or name in {"request", "raw"}:
            continue
        found.append((name, inspect.signature(method), typing.get_type_hints(method)))
    return found


def _has_no_default(parameter: inspect.Parameter) -> bool:
    default: object = parameter.default  # pyright: ignore[reportAny] - a default can be any value
    return default is inspect.Parameter.empty


def arguments(signature: inspect.Signature, hints: dict[str, object]) -> dict[str, object]:
    args: dict[str, object] = {}
    for parameter in list(signature.parameters.values())[1:]:
        if parameter.name == "reason":
            args[parameter.name] = "audit"
        elif _has_no_default(parameter):
            args[parameter.name] = sample(hints[parameter.name], parameter.name)
    return args


def _request_problems(name: str, path: str, headers: Mapping[str, str], *, takes_reason: bool) -> list[str]:
    problems: list[str] = []
    if "{" in path or "}" in path:
        problems.append(f"{name}: unfilled route {path}")
    if takes_reason and headers.get("x-audit-log-reason") != "audit":
        problems.append(f"{name}: reason not sent")
    if _TOKEN_ROUTE.match(path) and "authorization" in headers:
        problems.append(f"{name}: bot token sent on token route {path}")
    return problems


def test_every_endpoint_fills_its_route_and_forwards_reason_and_credentials() -> None:
    problems: list[str] = []
    called = 0

    async def main() -> None:
        nonlocal called
        async with FakeDiscord(lambda _method, _path: (200, {}, b"{}")) as fake:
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
                    problems.extend(_request_problems(name, path, headers, takes_reason="reason" in args))

    asyncio.run(main())
    assert problems == []
    assert called == len(endpoints()), "every public endpoint method was exercised"
    assert called > 200
