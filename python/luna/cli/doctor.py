"""``luna doctor``: checks the install offline, then (with ``--online``) the token and application.

Nothing here prints the token, not even a prefix of it: doctor output gets pasted into issues.
"""

from __future__ import annotations

import importlib.metadata
import platform
import sys
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from enum import IntFlag
from typing import Literal, cast

import luna
from luna._native import LunaNativeError, RestClient
from luna.errors import LunaError, Unauthorized
from luna.models.gateway import SessionStartLimit
from luna.rest import HTTPClient
from luna.runtime.intents import Intents

__all__ = ("ApplicationFlags", "Check", "offline_checks", "online_checks", "privileged_enabled", "render")

type Status = Literal["ok", "warn", "fail", "skip"]
_MIN_PYTHON = (3, 13)
_MIN_MSGSPEC = (0, 19)


@dataclass(frozen=True, slots=True)
class Check:
    status: Status
    name: str
    detail: str


class ApplicationFlags(IntFlag):
    """The ``*_LIMITED`` bits are what unverified bots under 100 servers get; they still allow the intent."""

    GATEWAY_PRESENCE = 1 << 12
    GATEWAY_PRESENCE_LIMITED = 1 << 13
    GATEWAY_GUILD_MEMBERS = 1 << 14
    GATEWAY_GUILD_MEMBERS_LIMITED = 1 << 15
    GATEWAY_MESSAGE_CONTENT = 1 << 18
    GATEWAY_MESSAGE_CONTENT_LIMITED = 1 << 19


_PRIVILEGED: tuple[tuple[Intents, ApplicationFlags], ...] = (
    (Intents.GUILD_PRESENCES, ApplicationFlags.GATEWAY_PRESENCE | ApplicationFlags.GATEWAY_PRESENCE_LIMITED),
    (Intents.GUILD_MEMBERS, ApplicationFlags.GATEWAY_GUILD_MEMBERS | ApplicationFlags.GATEWAY_GUILD_MEMBERS_LIMITED),
    (
        Intents.MESSAGE_CONTENT,
        ApplicationFlags.GATEWAY_MESSAGE_CONTENT | ApplicationFlags.GATEWAY_MESSAGE_CONTENT_LIMITED,
    ),
)


def privileged_enabled(flags: int) -> Intents:
    enabled = Intents(0)
    for intent, allowing_flags in _PRIVILEGED:
        if flags & allowing_flags:
            enabled |= intent

    return enabled


def _names(intents: Intents) -> str:
    return ", ".join(intent.name or str(intent.value) for intent in Intents if intent & intents) or "none"


def _version(text: str) -> tuple[int, ...]:
    parts: list[int] = []
    for piece in text.split("."):
        digits = "".join(character for character in piece if character.isdigit())
        if not digits:
            break
        parts.append(int(digits))

    return tuple(parts)


def _python() -> Check:
    found = sys.version_info[:2]
    detail = f"{platform.python_implementation()} {platform.python_version()}"
    if found < _MIN_PYTHON:
        return Check("fail", "python", f"{detail}; luna needs {'.'.join(map(str, _MIN_PYTHON))}+")
    return Check("ok", "python", detail)


def _native() -> list[Check]:
    try:
        import luna._native as native  # noqa: PLC0415 - the import itself is what is being checked
    except ImportError as error:
        return [Check("fail", "native", f"luna._native does not load: {error}; rebuild with `uv sync`")]

    # Read defensively: an extension built before the attribute existed still loads.
    profile = cast("object", getattr(native, "__build_profile__", None))
    profile_text = profile if isinstance(profile, str) else "unknown"
    build = f"luna._native {native.__version__} ({profile_text} build)"
    if profile_text == "debug":
        slow_build = f"{build}; debug builds are several times slower, rebuild with `uv sync`"
        checks = [Check("warn", "native", slow_build)]
    else:
        checks = [Check("ok", "native", build)]

    if native.__version__ != luna.__version__:
        checks.append(
            Check(
                "warn",
                "native version",
                f"extension is {native.__version__}, Python package is {luna.__version__}; rebuild with `uv sync`",
            )
        )

    return checks


def _msgspec() -> Check:
    try:
        found = importlib.metadata.version("msgspec")
    except importlib.metadata.PackageNotFoundError:
        return Check("fail", "msgspec", "not installed")
    if _version(found) < _MIN_MSGSPEC:
        return Check("fail", "msgspec", f"{found}; luna needs {'.'.join(map(str, _MIN_MSGSPEC))}+")
    return Check("ok", "msgspec", found)


def offline_checks() -> list[Check]:
    return [_python(), *_native(), _msgspec()]


async def _call[T](name: str, fn: Callable[[], Awaitable[T]]) -> T | Check:
    try:
        return await fn()
    except Unauthorized:
        return Check("fail", name, "Discord rejected the token (401); reset it in the Developer Portal")
    except (LunaError, LunaNativeError) as error:
        return Check("fail", name, f"{type(error).__name__}: {error}")


def _requested_intents(requested: Intents, enabled: Intents) -> Check:
    privileged = requested & Intents.privileged()
    missing = privileged & ~enabled
    if missing:
        why = f"the bot requests {_names(missing)} but the portal does not enable it"
        return Check("fail", "requested intents", f"{why}; the gateway will close with 4014")
    return Check("ok", "requested intents", f"privileged requested: {_names(privileged)}")


def _session_starts(limit: SessionStartLimit, shard_count: int) -> Check:
    starts = f"{limit.remaining}/{limit.total} left, resets in {limit.reset_after / 3_600_000:.1f} h"
    if limit.remaining == 0:
        return Check("fail", "session starts", f"{starts}; the bot cannot identify until then")
    if limit.remaining < shard_count:
        return Check("warn", "session starts", f"{starts}; fewer than one per recommended shard")
    return Check("ok", "session starts", starts)


async def online_checks(token: str, *, requested: Intents | None = None, base_url: str | None = None) -> list[Check]:
    """Sends three GET requests, none of which count against the daily session start limit."""
    rest = HTTPClient(RestClient(token, base_url=base_url, max_retries=0))
    checks: list[Check] = []

    user = await _call("token", rest.get_current_user)
    if isinstance(user, Check):
        # Every later request would fail the same way.
        return [user]
    checks.append(Check("ok", "token", f"valid for {user.username} ({user.id})"))

    app = await _call("application", rest.get_current_application)
    if isinstance(app, Check):
        checks.append(app)
    else:
        checks.append(Check("ok", "application", f"{app.name or 'unnamed'} ({app.id})"))
        enabled = privileged_enabled(app.flags)
        checks.append(Check("ok", "privileged intents", f"enabled in the portal: {_names(enabled)}"))
        if requested is not None:
            checks.append(_requested_intents(requested, enabled))

    gateway = await _call("gateway", rest.get_gateway_bot)
    if isinstance(gateway, Check):
        checks.append(gateway)
        return checks

    limit = gateway.session_start_limit
    checks.append(Check("ok", "shards", f"{gateway.shards} recommended, max_concurrency {limit.max_concurrency}"))
    checks.append(_session_starts(limit, gateway.shards))
    return checks


def render(checks: list[Check]) -> list[str]:
    name_width = max((len(check.name) for check in checks), default=0)
    return [f"[{check.status:^4}] {check.name:<{name_width}}  {check.detail}" for check in checks]
