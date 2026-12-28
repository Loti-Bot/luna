"""Marks REST requests someone is waiting on, so the global rate limit serves them first."""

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
