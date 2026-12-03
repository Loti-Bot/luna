"""Marks REST requests someone is waiting on, so the global rate limit serves them first.

When a process reaches its share of Discord's global limit, requests queue. Urgent ones (a
command's reply, a button's update) go ahead of the rest, so background work such as role
syncs and log posts waits instead of the person who ran the command. The mark is a context
variable: tasks started while it is set inherit it.
"""

from __future__ import annotations

from collections.abc import Generator
from contextlib import contextmanager
from contextvars import ContextVar

__all__ = ("is_urgent", "urgent")

_urgent: ContextVar[bool] = ContextVar("luna_rest_urgent", default=False)


def is_urgent() -> bool:
    return _urgent.get()


@contextmanager
def urgent(enabled: bool = True) -> Generator[None]:
    """Requests sent inside the block, and by tasks started inside it, are urgent (or not)."""
    token = _urgent.set(enabled)
    try:
        yield
    finally:
        _urgent.reset(token)
