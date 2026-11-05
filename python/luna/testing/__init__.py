"""Unit-test bots without a Discord connection.

:class:`BotHarness` runs your real :class:`~luna.Bot` against a fake Discord, injects messages and
interactions, and returns :class:`Outcome` records of what the bot sent. :class:`Factory` builds
the models those events are made of. With pytest, the ``luna`` plugin (installed with Luna)
provides ``luna_factory``, ``luna_make_bot`` and ``luna_harness`` fixtures; nothing here
depends on it. See ``docs/testing.md``.
"""

from __future__ import annotations

from luna.testing.factories import (
    APPLICATION_ID,
    AUTHOR_ID,
    BASIC_PERMISSIONS,
    CHANNEL_ID,
    GUILD_ID,
    OWNER_ID,
    Factory,
    OptionValue,
)
from luna.testing.fakes import FakeBot, FakeDiscord, Reply, not_found
from luna.testing.harness import BotHarness, FakeDiscordAPI, Outcome, UnhandledError
from luna.testing.records import (
    Choice,
    Followup,
    InteractionReply,
    MessageEdit,
    OtherRequest,
    Record,
    ResponseEdit,
    SentMessage,
)

__all__ = (
    "APPLICATION_ID",
    "AUTHOR_ID",
    "BASIC_PERMISSIONS",
    "CHANNEL_ID",
    "GUILD_ID",
    "OWNER_ID",
    "BotHarness",
    "Choice",
    "Factory",
    "FakeBot",
    "FakeDiscord",
    "FakeDiscordAPI",
    "Followup",
    "InteractionReply",
    "MessageEdit",
    "OptionValue",
    "OtherRequest",
    "Outcome",
    "Record",
    "Reply",
    "ResponseEdit",
    "SentMessage",
    "UnhandledError",
    "not_found",
)
