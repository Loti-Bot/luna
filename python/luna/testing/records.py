"""Typed records of what a bot sent to the fake Discord.

Each REST request the harness recognises becomes one record. Message bodies are decoded back into
the same :class:`~luna.models.MessagePayload` the bot built, so tests assert on fields rather
than JSON.
"""

from __future__ import annotations

import email.parser
import email.policy
import re
from collections.abc import Iterator, Sequence
from dataclasses import dataclass
from typing import ClassVar

import msgspec
from msgspec import UNSET

from luna.models import (
    ActionRow,
    Button,
    Component,
    Container,
    Embed,
    MessagePayload,
    ModalPayload,
    OverflowMenu,
    Section,
)

__all__ = (
    "Choice",
    "Followup",
    "InteractionReply",
    "MessageEdit",
    "OtherRequest",
    "Record",
    "ResponseEdit",
    "SentMessage",
)

EPHEMERAL = 1 << 6

# Interaction callback types (https://discord.com/developers/docs/interactions/receiving-and-responding).
MESSAGE = 4
DEFERRED_MESSAGE = 5
DEFERRED_UPDATE = 6
UPDATE_MESSAGE = 7
AUTOCOMPLETE_RESULT = 8
MODAL = 9


class Choice(msgspec.Struct, frozen=True):
    """One autocomplete suggestion as it was sent."""

    name: str
    value: str | int | float


class _Choices(msgspec.Struct):
    choices: list[Choice]


class _Callback(msgspec.Struct):
    type: int
    data: msgspec.Raw = msgspec.Raw(b"null")


_payload = msgspec.json.Decoder(MessagePayload)
_modal = msgspec.json.Decoder(ModalPayload)
_choices = msgspec.json.Decoder(_Choices)
_callback = msgspec.json.Decoder(_Callback)


def _custom_ids(components: Sequence[Component]) -> Iterator[str]:
    for component in components:
        match component:
            case ActionRow(components=items):
                for item in items:
                    if isinstance(item, OverflowMenu):
                        yield from _menu_ids(item)
                    # Link and premium buttons have no custom_id; every other item does.
                    elif isinstance(item.custom_id, str):
                        yield item.custom_id
            case Section(accessory=Button(custom_id=str() as custom_id)):
                yield custom_id
            case Section(accessory=OverflowMenu() as menu):
                yield from _menu_ids(menu)
            case Container(components=children):
                yield from _custom_ids([c for c in children if isinstance(c, ActionRow | Section)])
            case _:
                pass


def _menu_ids(menu: OverflowMenu) -> Iterator[str]:
    for group in menu.groups:
        yield from (item.custom_id for item in group.components if isinstance(item.custom_id, str))


@dataclass(frozen=True, slots=True)
class _Carries:
    """Shared accessors for records that carry a message body."""

    body: MessagePayload

    @property
    def content(self) -> str | None:
        return self.body.content if isinstance(self.body.content, str) else None

    @property
    def embeds(self) -> list[Embed]:
        return self.body.embeds if isinstance(self.body.embeds, list) else []

    @property
    def components(self) -> list[Component]:
        return self.body.components if isinstance(self.body.components, list) else []

    @property
    def ephemeral(self) -> bool:
        return isinstance(self.body.flags, int) and bool(self.body.flags & EPHEMERAL)

    def custom_ids(self) -> list[str]:
        """The ``custom_id`` of every button, select and menu item, in layout order, ready for ``harness.click``."""
        return list(_custom_ids(self.components))


@dataclass(frozen=True, slots=True)
class SentMessage(_Carries):
    """``POST /channels/{channel_id}/messages``: a new channel message, such as a prefix command's reply."""

    channel_id: int
    message_id: int
    """The id the fake gave the created message."""
    files: tuple[str, ...] = ()

    @property
    def reply_to(self) -> int | None:
        """The message this one replies to, if any."""
        ref = self.body.message_reference
        return ref.message_id if ref is not UNSET and isinstance(ref.message_id, int) else None


@dataclass(frozen=True, slots=True)
class MessageEdit(_Carries):
    """``PATCH /channels/{channel_id}/messages/{message_id}``."""

    channel_id: int
    message_id: int
    files: tuple[str, ...] = ()


@dataclass(frozen=True, slots=True)
class InteractionReply:
    """``POST /interactions/{id}/{token}/callback``: the one initial response to an interaction.

    Exactly one of :attr:`message`, :attr:`modal` and :attr:`choices` is meaningful, depending on
    :attr:`type`: a message for ``MESSAGE``, ``DEFERRED_MESSAGE`` and ``UPDATE_MESSAGE``, a modal for
    ``MODAL``, choices for ``AUTOCOMPLETE_RESULT``, and nothing for ``DEFERRED_UPDATE``.
    """

    MESSAGE: ClassVar[int] = MESSAGE
    DEFERRED_MESSAGE: ClassVar[int] = DEFERRED_MESSAGE
    DEFERRED_UPDATE: ClassVar[int] = DEFERRED_UPDATE
    UPDATE_MESSAGE: ClassVar[int] = UPDATE_MESSAGE
    AUTOCOMPLETE_RESULT: ClassVar[int] = AUTOCOMPLETE_RESULT
    MODAL: ClassVar[int] = MODAL

    interaction_id: int
    token: str
    type: int
    message: MessagePayload | None = None
    modal: ModalPayload | None = None
    choices: tuple[Choice, ...] = ()
    files: tuple[str, ...] = ()

    @property
    def deferred(self) -> bool:
        return self.type in {DEFERRED_MESSAGE, DEFERRED_UPDATE}

    @property
    def content(self) -> str | None:
        if self.message is None:
            return None
        return self.message.content if isinstance(self.message.content, str) else None

    @property
    def ephemeral(self) -> bool:
        flags = self.message.flags if self.message is not None else UNSET
        return isinstance(flags, int) and bool(flags & EPHEMERAL)

    def custom_ids(self) -> list[str]:
        if self.message is None or not isinstance(self.message.components, list):
            return []
        return list(_custom_ids(self.message.components))


@dataclass(frozen=True, slots=True)
class Followup(_Carries):
    """``POST /webhooks/{application_id}/{token}``: a message after the initial response."""

    token: str
    message_id: int
    files: tuple[str, ...] = ()


@dataclass(frozen=True, slots=True)
class ResponseEdit(_Carries):
    """``PATCH /webhooks/{application_id}/{token}/messages/{message}``: an edit of the original
    response (``message_id`` is ``None``), which is how a deferred response is completed, or of a
    follow-up."""

    token: str
    message_id: int | None
    files: tuple[str, ...] = ()


@dataclass(frozen=True, slots=True)
class OtherRequest:
    """Any request the harness does not model, such as reactions or typing."""

    method: str
    path: str
    """Without the ``/api/v10`` prefix and the query string."""
    body: bytes


type Record = SentMessage | MessageEdit | InteractionReply | Followup | ResponseEdit | OtherRequest

_SNOWFLAKE = r"(\d+)"
_PATH_PART = r"([^/]+)"
CHANNEL_MESSAGES = re.compile(rf"/channels/{_SNOWFLAKE}/messages")
CHANNEL_MESSAGE = re.compile(rf"/channels/{_SNOWFLAKE}/messages/{_SNOWFLAKE}")
CALLBACK = re.compile(rf"/interactions/{_SNOWFLAKE}/{_PATH_PART}/callback")
FOLLOWUP = re.compile(rf"/webhooks/{_SNOWFLAKE}/{_PATH_PART}")
WEBHOOK_MESSAGE = re.compile(rf"/webhooks/{_SNOWFLAKE}/{_PATH_PART}/messages/(@original|\d+)")


def split_body(headers: dict[str, str], body: bytes) -> tuple[bytes, tuple[str, ...]]:
    """The JSON part of a request and the names of any uploaded files.

    Requests with files are ``multipart/form-data`` with the JSON in a ``payload_json`` part.
    """
    kind = headers.get("content-type", "")
    if not kind.startswith("multipart/"):
        return body, ()
    parsed = email.parser.BytesParser(policy=email.policy.HTTP).parsebytes(
        f"Content-Type: {kind}\r\n\r\n".encode() + body
    )
    payload = b""
    files: list[str] = []
    for part in parsed.iter_parts():
        raw = part.get_payload(decode=True)
        name = part.get_param("name", header="content-disposition")
        filename = part.get_filename()
        if filename is not None:
            files.append(filename)
        elif name == "payload_json" and isinstance(raw, bytes):
            payload = raw
    return payload, tuple(files)


def decode_payload(body: bytes) -> MessagePayload:
    return _payload.decode(body) if body else MessagePayload()


def decode_reply(interaction_id: int, token: str, body: bytes, files: tuple[str, ...]) -> InteractionReply:
    callback = _callback.decode(body)
    data = bytes(callback.data)
    if data == b"null":
        return InteractionReply(interaction_id, token, callback.type, files=files)
    if callback.type == AUTOCOMPLETE_RESULT:
        return InteractionReply(interaction_id, token, callback.type, choices=tuple(_choices.decode(data).choices))
    if callback.type == MODAL:
        return InteractionReply(interaction_id, token, callback.type, modal=_modal.decode(data))
    return InteractionReply(interaction_id, token, callback.type, message=_payload.decode(data), files=files)
