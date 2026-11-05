"""pytest fixtures for :mod:`luna.testing`, registered through the ``pytest11`` entry point.

Override ``luna_make_bot`` in your ``conftest.py`` to return your own bot class; ``luna_harness``
then runs it. The harness is returned unstarted because fixtures here are synchronous (no async
plugin is assumed): enter it with ``async with luna_harness as h:`` inside the test.
"""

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
    """Builds the bot under test. The default is a plain ``Bot`` with the ``!`` prefix."""

    def make(rest: RestConfig) -> Bot:
        return Bot("token", prefix="!", rest=rest)

    return make


@pytest.fixture
def luna_harness(luna_make_bot: Callable[[RestConfig], Bot], luna_factory: Factory) -> BotHarness[Bot]:
    """An unstarted :class:`~luna.testing.BotHarness` around ``luna_make_bot``."""
    return BotHarness(luna_make_bot, factory=luna_factory)
