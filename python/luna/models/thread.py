from __future__ import annotations

import msgspec
from msgspec import UNSET, UnsetType

from luna.models.base import Model, Payload
from luna.models.channel import Channel, ThreadMember
from luna.models.message import Message, MessagePayload

__all__ = (
    "ForumThread",
    "ForumThreadCreatePayload",
    "ThreadCreatePayload",
    "ThreadEditPayload",
    "ThreadFromMessagePayload",
    "ThreadList",
)


class ThreadEditPayload(Payload, kw_only=True):
    """Body of Modify Channel for a thread."""

    name: str | UnsetType = UNSET
    archived: bool | UnsetType = UNSET
    auto_archive_duration: int | UnsetType = UNSET
    locked: bool | UnsetType = UNSET
    invitable: bool | UnsetType = UNSET
    rate_limit_per_user: int | UnsetType | None = UNSET
    flags: int | UnsetType = UNSET
    applied_tags: list[int] | UnsetType = UNSET


class ThreadFromMessagePayload(Payload, kw_only=True):
    """Body of Start Thread from Message."""

    name: str
    auto_archive_duration: int | UnsetType = UNSET
    rate_limit_per_user: int | UnsetType | None = UNSET


class ThreadCreatePayload(ThreadFromMessagePayload, kw_only=True):
    """Body of Start Thread without Message. Discord defaults ``type`` to a private thread."""

    type: int | UnsetType = UNSET
    invitable: bool | UnsetType = UNSET


class ThreadList(Model, kw_only=True):
    """Threads plus the current user's membership in each; ``has_more`` is set on archived lists."""

    threads: list[Channel] = msgspec.field(default_factory=list[Channel])
    members: list[ThreadMember] = msgspec.field(default_factory=list[ThreadMember])
    has_more: bool = False


class ForumThreadCreatePayload(ThreadFromMessagePayload, kw_only=True):
    """Body of Start Thread in Forum or Media Channel: a post and its first message."""

    message: MessagePayload
    applied_tags: list[int] | UnsetType = UNSET


class ForumThread(Channel, kw_only=True):
    """A thread returned by Start Thread in Forum or Media Channel, with its first message."""

    message: Message | None = None
