"""Emojis, stickers and soundboard sounds: what Discord's permissions call guild expressions."""

from __future__ import annotations

from typing import override

import msgspec
from msgspec import UNSET, UnsetType

from luna.models._state import client
from luna.models.base import Model, Payload, guild_of
from luna.models.user import User

__all__ = (
    "Emoji",
    "EmojiCreatePayload",
    "EmojiEditPayload",
    "PartialEmoji",
    "SoundboardSound",
    "SoundboardSoundCreatePayload",
    "SoundboardSoundEditPayload",
    "Sticker",
    "StickerEditPayload",
    "StickerItem",
    "StickerPack",
)


class PartialEmoji(Model, kw_only=True):
    id: int | None = None
    name: str | None = None
    animated: bool = False

    @override
    def __str__(self) -> str:
        if self.id is None:
            return self.name or ""
        return f"<{'a' if self.animated else ''}:{self.name}:{self.id}>"


class Emoji(PartialEmoji, kw_only=True):
    roles: list[int] = msgspec.field(default_factory=list[int])
    user: User | None = None
    require_colons: bool = True
    managed: bool = False
    available: bool = True


class EmojiCreatePayload(Payload, kw_only=True):
    """``image`` is a 128x128 data URI. ``roles`` only applies to guild emojis."""

    name: str
    image: str
    roles: list[int] | UnsetType = UNSET


class EmojiEditPayload(Payload, kw_only=True):
    """``roles`` only applies to guild emojis."""

    name: str | UnsetType = UNSET
    roles: list[int] | UnsetType | None = UNSET


class StickerItem(Model, kw_only=True):
    """The smallest sticker representation, as attached to messages."""

    id: int
    name: str
    format_type: int


class Sticker(Model, kw_only=True):
    id: int
    name: str
    pack_id: int | None = None
    description: str | None = None
    tags: str = ""
    type: int = 0
    format_type: int = 0
    available: bool = True
    guild_id: int | None = None
    user: User | None = None
    sort_value: int | None = None

    async def edit(self, payload: StickerEditPayload, *, reason: str | None = None) -> Sticker:
        guild_id = guild_of(self.guild_id, "sticker")
        return await client().edit_guild_sticker(guild_id, self.id, payload, reason=reason)

    async def delete(self, *, reason: str | None = None) -> None:
        await client().delete_guild_sticker(guild_of(self.guild_id, "sticker"), self.id, reason=reason)


class StickerPack(Model, kw_only=True):
    id: int
    name: str
    stickers: list[Sticker] = msgspec.field(default_factory=list[Sticker])
    sku_id: int | None = None
    cover_sticker_id: int | None = None
    description: str = ""
    banner_asset_id: int | None = None


class StickerEditPayload(Payload, kw_only=True):
    name: str | UnsetType = UNSET
    description: str | UnsetType | None = UNSET
    tags: str | UnsetType = UNSET


class SoundboardSound(Model, kw_only=True):
    sound_id: int
    name: str
    volume: float = 1.0
    emoji_id: int | None = None
    emoji_name: str | None = None
    guild_id: int | None = None
    available: bool = True
    user: User | None = None

    async def edit(self, payload: SoundboardSoundEditPayload, *, reason: str | None = None) -> SoundboardSound:
        guild_id = guild_of(self.guild_id, "soundboard sound")
        return await client().edit_guild_soundboard_sound(guild_id, self.sound_id, payload, reason=reason)

    async def delete(self, *, reason: str | None = None) -> None:
        guild_id = guild_of(self.guild_id, "soundboard sound")
        await client().delete_guild_soundboard_sound(guild_id, self.sound_id, reason=reason)


class SoundboardSoundCreatePayload(Payload, kw_only=True):
    """``sound`` is an mp3 or ogg data URI: at most 512 KB and 5.2 seconds."""

    name: str
    sound: str
    volume: float | UnsetType | None = UNSET
    emoji_id: int | UnsetType | None = UNSET
    emoji_name: str | UnsetType | None = UNSET


class SoundboardSoundEditPayload(Payload, kw_only=True):
    name: str | UnsetType = UNSET
    volume: float | UnsetType | None = UNSET
    emoji_id: int | UnsetType | None = UNSET
    emoji_name: str | UnsetType | None = UNSET
