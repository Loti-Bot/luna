# pyright: reportImportCycles=false
# Type-only imports of the client and AllowedMentions, both of which import models.
"""The REST client that model methods such as ``message.reply()`` call through.

Models are plain structs decoded straight from JSON, so they carry no reference to a client.
Instead :class:`~luna.Bot` binds its client to the current context when it is created and
again in its dispatch loop, so every listener and command sees the bot that received the
event. Scripts that only use :class:`~luna.rest.HTTPClient` call :func:`bind` themselves.
"""

from __future__ import annotations

from contextvars import ContextVar, Token
from dataclasses import dataclass
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from luna.models.message import AllowedMentions
    from luna.rest import HTTPClient

__all__ = ("Binding", "bind", "binding", "client")


@dataclass(frozen=True, slots=True)
class Binding:
    rest: HTTPClient
    allowed_mentions: AllowedMentions | None
    """Used by model methods that send messages when no ``allowed_mentions`` is passed;
    ``None`` pings users only, matching :class:`~luna.Bot`."""


_current: ContextVar[Binding] = ContextVar("luna_binding")


def bind(rest: HTTPClient, allowed_mentions: AllowedMentions | None = None) -> Token[Binding]:
    """Makes model methods in this context, and in tasks created from it, use ``rest``."""
    return _current.set(Binding(rest, allowed_mentions))


def binding() -> Binding:
    try:
        return _current.get()
    except LookupError:
        msg = "no REST client is bound: model methods need a running Bot, or luna.bind(http) for HTTPClient alone"
        raise RuntimeError(msg) from None


def client() -> HTTPClient:
    return binding().rest
