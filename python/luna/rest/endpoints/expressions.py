"""Guild and application emojis, stickers and soundboard sounds."""

from __future__ import annotations

import msgspec

from luna.models import (
    Emoji,
    EmojiCreatePayload,
    EmojiEditPayload,
    SoundboardSound,
    SoundboardSoundCreatePayload,
    SoundboardSoundEditPayload,
    Sticker,
    StickerEditPayload,
    StickerPack,
)
from luna.rest.route import File, Route
from luna.rest.transport import Transport, decoder

__all__ = ("ExpressionEndpoints",)


class _Emojis(msgspec.Struct, gc=False):
    items: list[Emoji] = msgspec.field(default_factory=list[Emoji])


class _Sounds(msgspec.Struct, gc=False):
    items: list[SoundboardSound] = msgspec.field(default_factory=list[SoundboardSound])


class _StickerPacks(msgspec.Struct, gc=False):
    sticker_packs: list[StickerPack] = msgspec.field(default_factory=list[StickerPack])


_emoji = decoder(Emoji)
_emoji_list = decoder(list[Emoji])
_emoji_items = decoder(_Emojis)
_sticker = decoder(Sticker)
_stickers = decoder(list[Sticker])
_sticker_pack = decoder(StickerPack)
_sticker_packs = decoder(_StickerPacks)
_sound = decoder(SoundboardSound)
_sound_list = decoder(list[SoundboardSound])
_sound_items = decoder(_Sounds)


class ExpressionEndpoints(Transport):
    __slots__: tuple[str, ...] = ()

    async def get_guild_emojis(self, guild_id: int) -> list[Emoji]:
        route = Route.of("GET", "/guilds/{guild_id}/emojis", guild_id=guild_id)
        return _emoji_list.decode(await self.raw(route))

    async def get_guild_emoji(self, guild_id: int, emoji_id: int) -> Emoji:
        return _emoji.decode(await self.raw(_guild_emoji_route("GET", guild_id, emoji_id)))

    async def create_guild_emoji(
        self, guild_id: int, payload: EmojiCreatePayload, *, reason: str | None = None
    ) -> Emoji:
        """The image may be at most 256 KiB."""
        route = Route.of("POST", "/guilds/{guild_id}/emojis", guild_id=guild_id)
        return _emoji.decode(await self.raw(route, json=payload, reason=reason))

    async def edit_guild_emoji(
        self, guild_id: int, emoji_id: int, payload: EmojiEditPayload, *, reason: str | None = None
    ) -> Emoji:
        route = _guild_emoji_route("PATCH", guild_id, emoji_id)
        return _emoji.decode(await self.raw(route, json=payload, reason=reason))

    async def delete_guild_emoji(self, guild_id: int, emoji_id: int, *, reason: str | None = None) -> None:
        _ = await self.raw(_guild_emoji_route("DELETE", guild_id, emoji_id), reason=reason)

    async def get_application_emojis(self, application_id: int) -> list[Emoji]:
        route = Route.of("GET", "/applications/{application_id}/emojis", application_id=application_id)
        return _emoji_items.decode(await self.raw(route)).items

    async def get_application_emoji(self, application_id: int, emoji_id: int) -> Emoji:
        return _emoji.decode(await self.raw(_application_emoji_route("GET", application_id, emoji_id)))

    async def create_application_emoji(self, application_id: int, payload: EmojiCreatePayload) -> Emoji:
        route = Route.of("POST", "/applications/{application_id}/emojis", application_id=application_id)
        return _emoji.decode(await self.raw(route, json=payload))

    async def edit_application_emoji(self, application_id: int, emoji_id: int, payload: EmojiEditPayload) -> Emoji:
        return _emoji.decode(await self.raw(_application_emoji_route("PATCH", application_id, emoji_id), json=payload))

    async def delete_application_emoji(self, application_id: int, emoji_id: int) -> None:
        _ = await self.raw(_application_emoji_route("DELETE", application_id, emoji_id))

    async def get_sticker(self, sticker_id: int) -> Sticker:
        return _sticker.decode(await self.raw(Route.of("GET", "/stickers/{sticker_id}", sticker_id=sticker_id)))

    async def get_sticker_packs(self) -> list[StickerPack]:
        return _sticker_packs.decode(await self.raw(Route.of("GET", "/sticker-packs"))).sticker_packs

    async def get_sticker_pack(self, pack_id: int) -> StickerPack:
        route = Route.of("GET", "/sticker-packs/{pack_id}", pack_id=pack_id)
        return _sticker_pack.decode(await self.raw(route))

    async def get_guild_stickers(self, guild_id: int) -> list[Sticker]:
        route = Route.of("GET", "/guilds/{guild_id}/stickers", guild_id=guild_id)
        return _stickers.decode(await self.raw(route))

    async def get_guild_sticker(self, guild_id: int, sticker_id: int) -> Sticker:
        return _sticker.decode(await self.raw(_guild_sticker_route("GET", guild_id, sticker_id)))

    async def create_guild_sticker(
        self,
        guild_id: int,
        *,
        name: str,
        tags: str,
        file: File,
        description: str = "",
        reason: str | None = None,
    ) -> Sticker:
        """Uploads a PNG, APNG, GIF or Lottie JSON sticker of at most 512 KiB.

        ``tags`` is the autocomplete text, usually the name of a matching unicode emoji.
        """
        route = Route.of("POST", "/guilds/{guild_id}/stickers", guild_id=guild_id)
        form = (("name", name), ("description", description), ("tags", tags))
        return _sticker.decode(await self.raw(route, form=form, files={"file": file}, reason=reason))

    async def edit_guild_sticker(
        self, guild_id: int, sticker_id: int, payload: StickerEditPayload, *, reason: str | None = None
    ) -> Sticker:
        route = _guild_sticker_route("PATCH", guild_id, sticker_id)
        return _sticker.decode(await self.raw(route, json=payload, reason=reason))

    async def delete_guild_sticker(self, guild_id: int, sticker_id: int, *, reason: str | None = None) -> None:
        _ = await self.raw(_guild_sticker_route("DELETE", guild_id, sticker_id), reason=reason)

    async def get_default_soundboard_sounds(self) -> list[SoundboardSound]:
        return _sound_list.decode(await self.raw(Route.of("GET", "/soundboard-default-sounds")))

    async def get_guild_soundboard_sounds(self, guild_id: int) -> list[SoundboardSound]:
        route = Route.of("GET", "/guilds/{guild_id}/soundboard-sounds", guild_id=guild_id)
        return _sound_items.decode(await self.raw(route)).items

    async def get_guild_soundboard_sound(self, guild_id: int, sound_id: int) -> SoundboardSound:
        return _sound.decode(await self.raw(_sound_route("GET", guild_id, sound_id)))

    async def create_guild_soundboard_sound(
        self, guild_id: int, payload: SoundboardSoundCreatePayload, *, reason: str | None = None
    ) -> SoundboardSound:
        route = Route.of("POST", "/guilds/{guild_id}/soundboard-sounds", guild_id=guild_id)
        return _sound.decode(await self.raw(route, json=payload, reason=reason))

    async def edit_guild_soundboard_sound(
        self, guild_id: int, sound_id: int, payload: SoundboardSoundEditPayload, *, reason: str | None = None
    ) -> SoundboardSound:
        route = _sound_route("PATCH", guild_id, sound_id)
        return _sound.decode(await self.raw(route, json=payload, reason=reason))

    async def delete_guild_soundboard_sound(self, guild_id: int, sound_id: int, *, reason: str | None = None) -> None:
        _ = await self.raw(_sound_route("DELETE", guild_id, sound_id), reason=reason)


def _guild_emoji_route(method: str, guild_id: int, emoji_id: int) -> Route:
    return Route.of(method, "/guilds/{guild_id}/emojis/{emoji_id}", guild_id=guild_id, emoji_id=emoji_id)


def _application_emoji_route(method: str, application_id: int, emoji_id: int) -> Route:
    return Route.of(
        method,
        "/applications/{application_id}/emojis/{emoji_id}",
        application_id=application_id,
        emoji_id=emoji_id,
    )


def _guild_sticker_route(method: str, guild_id: int, sticker_id: int) -> Route:
    return Route.of(method, "/guilds/{guild_id}/stickers/{sticker_id}", guild_id=guild_id, sticker_id=sticker_id)


def _sound_route(method: str, guild_id: int, sound_id: int) -> Route:
    return Route.of(
        method,
        "/guilds/{guild_id}/soundboard-sounds/{sound_id}",
        guild_id=guild_id,
        sound_id=sound_id,
    )
