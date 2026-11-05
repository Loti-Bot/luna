"""Fakes shared by Luna's own tests. The reusable parts live in :mod:`luna.testing`."""

from __future__ import annotations

from luna.models import Message, User
from luna.testing import AUTHOR_ID, CHANNEL_ID, GUILD_ID, OWNER_ID, FakeBot, FakeDiscord, Reply

__all__ = ("AUTHOR", "OWNER_ID", "FakeBot", "FakeDiscord", "Reply", "message")

AUTHOR = User(id=AUTHOR_ID, username="author")


def message(content: str, *, mentions: list[User] | None = None) -> Message:
    return Message(
        id=300000000000000001,
        channel_id=CHANNEL_ID,
        guild_id=GUILD_ID,
        author=AUTHOR,
        content=content,
        mentions=mentions or [],
    )
