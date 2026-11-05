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
    """The application flags that say which privileged intents the Developer Portal allows.

    The ``*_LIMITED`` bits are what unverified bots under 100 servers get; they still allow the intent.
    """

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
    """The privileged intents an application with these flags may request."""
    enabled = Intents(0)
    for intent, bits in _PRIVILEGED:
        if flags & bits:
            enabled |= intent
    return enabled


def _names(intents: Intents) -> str:
    return ", ".join(i.name or str(i.value) for i in Intents if i & intents) or "none"


def _version(text: str) -> tuple[int, ...]:
    parts: list[int] = []
    for piece in text.split("."):
        digits = "".join(c for c in piece if c.isdigit())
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
    except ImportError as e:
        return [Check("fail", "native", f"luna._native does not load: {e}; rebuild with `uv sync`")]
    # Read defensively: an extension built before the attribute existed still loads.
    profile = cast("object", getattr(native, "__build_profile__", None))
    profile_text = profile if isinstance(profile, str) else "unknown"
    checks = [
        Check(
            "warn" if profile_text == "debug" else "ok",
            "native",
            f"luna._native {native.__version__} ({profile_text} build)"
            + ("; debug builds are several times slower, rebuild with `uv sync`" if profile_text == "debug" else ""),
        )
    ]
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
    except (LunaError, LunaNativeError) as e:
        return Check("fail", name, f"{type(e).__name__}: {e}")


async def online_checks(token: str, *, requested: Intents | None = None, base_url: str | None = None) -> list[Check]:
    """Token, application and gateway checks. Three GET requests, none of which count against
    the daily session start limit."""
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
            missing = Intents(requested & Intents.privileged() & ~enabled)
            if missing:
                why = f"the bot requests {_names(missing)} but the portal does not enable it"
                checks.append(Check("fail", "requested intents", f"{why}; the gateway will close with 4014"))
            else:
                checks.append(
                    Check(
                        "ok", "requested intents", f"privileged requested: {_names(requested & Intents.privileged())}"
                    )
                )

    gateway = await _call("gateway", rest.get_gateway_bot)
    if isinstance(gateway, Check):
        checks.append(gateway)
        return checks
    limit = gateway.session_start_limit
    checks.append(Check("ok", "shards", f"{gateway.shards} recommended, max_concurrency {limit.max_concurrency}"))
    starts = f"{limit.remaining}/{limit.total} left, resets in {limit.reset_after / 3_600_000:.1f} h"
    if limit.remaining == 0:
        checks.append(Check("fail", "session starts", f"{starts}; the bot cannot identify until then"))
    elif limit.remaining < gateway.shards:
        checks.append(Check("warn", "session starts", f"{starts}; fewer than one per recommended shard"))
    else:
        checks.append(Check("ok", "session starts", starts))
    return checks


def render(checks: list[Check]) -> list[str]:
    width = max((len(c.name) for c in checks), default=0)
    return [f"[{c.status:^4}] {c.name:<{width}}  {c.detail}" for c in checks]
