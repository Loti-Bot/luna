"""pytest fixtures for :mod:`luna.testing`, registered through the ``pytest11`` entry point."""

from __future__ import annotations

from collections.abc import Callable

import pytest

from luna.runtime.bot import Bot
from luna.runtime.config import RestConfig
from luna.testing.factories import Factory
from luna.testing.harness import BotHarness

__all__ = ("luna_factory", "luna_harness", "luna_make_bot")


@pytest.fixture
def luna_factory() -> Factory:
    """A fresh :class:`~luna.testing.Factory`, so ids restart in every test."""
    return Factory()


@pytest.fixture
def luna_make_bot() -> Callable[[RestConfig], Bot]:
    """Builds the bot under test, by default a plain ``Bot`` with the ``!`` prefix. Override it in ``conftest.py``."""

    def make(rest: RestConfig) -> Bot:
        return Bot("token", prefix="!", rest=rest)

    return make


@pytest.fixture
def luna_harness(luna_make_bot: Callable[[RestConfig], Bot], luna_factory: Factory) -> BotHarness[Bot]:
    """A :class:`~luna.testing.BotHarness` around ``luna_make_bot``. No async plugin is assumed, so it is
    returned unstarted: enter it with ``async with`` inside the test."""
    return BotHarness(luna_make_bot, factory=luna_factory)
