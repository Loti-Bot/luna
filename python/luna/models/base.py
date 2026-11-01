"""Struct bases and helpers shared by every model module.

Incoming payloads are decoded in lax mode so snowflakes, which Discord sends as strings,
arrive as ``int``. Structs are created with ``gc=False``: they hold no reference cycles,
and skipping GC tracking makes millions of short-lived event objects cheaper.
"""

from __future__ import annotations

import base64
from datetime import UTC, datetime
from typing import Protocol

import msgspec

__all__ = (
    "CDN",
    "DISCORD_EPOCH_MS",
    "HasId",
    "Model",
    "Payload",
    "Snowflake",
    "data_uri",
    "snowflake_id",
    "snowflake_time",
)

CDN = "https://cdn.discordapp.com"
DISCORD_EPOCH_MS = 1_420_070_400_000


def snowflake_time(snowflake: int) -> datetime:
    return datetime.fromtimestamp(((snowflake >> 22) + DISCORD_EPOCH_MS) / 1000, tz=UTC)


class HasId(Protocol):
    @property
    def id(self) -> int: ...


type Snowflake = int | HasId
"""An id, or any object with one: ``member.add_role(role)`` and ``member.add_role(role.id)`` both work."""


def snowflake_id(value: Snowflake) -> int:
    return value if isinstance(value, int) else value.id


def guild_of(guild_id: int | None, kind: str) -> int:
    """The guild id model methods need, or a clear error when the payload did not carry one."""
    if guild_id is None:
        raise ValueError(f"this {kind} has no guild_id; fetch it through its guild to act on it")
    return guild_id


class Model(msgspec.Struct, kw_only=True, omit_defaults=True, gc=False):
    """Base for payloads received from Discord."""


class Payload(msgspec.Struct, kw_only=True, omit_defaults=True, gc=False):
    """Base for payloads sent to Discord. Unset fields are left out of the JSON entirely.

    Fields typed ``X | None | UnsetType`` distinguish "leave unchanged" (``UNSET``, the
    default) from "clear" (``None``, sent as ``null``).
    """


_SIGNATURES: tuple[tuple[bytes, str], ...] = (
    (b"\x89PNG\r\n\x1a\n", "image/png"),
    (b"\xff\xd8\xff", "image/jpeg"),
    (b"GIF87a", "image/gif"),
    (b"GIF89a", "image/gif"),
    (b"OggS", "audio/ogg"),
    (b"ID3", "audio/mpeg"),
    (b"\xff\xfb", "audio/mpeg"),
    (b"\xff\xf3", "audio/mpeg"),
    (b"\xff\xf2", "audio/mpeg"),
)


def data_uri(data: bytes, content_type: str | None = None) -> str:
    """Encodes an image or sound as the ``data:`` URI Discord expects for "image data" fields.

    The type is detected from the file signature unless ``content_type`` is given.
    """
    if content_type is None:
        if data[:4] == b"RIFF" and data[8:12] == b"WEBP":
            content_type = "image/webp"
        else:
            content_type = next((mime for magic, mime in _SIGNATURES if data.startswith(magic)), None)
        if content_type is None:
            raise ValueError("unrecognised file type; pass content_type explicitly")
    return f"data:{content_type};base64,{base64.b64encode(data).decode()}"
