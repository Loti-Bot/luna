# pyright: reportImportCycles=false
# Model methods return and build higher-level resources (User.send returns a Message);
# those imports are type-only or deferred into the method, so nothing cycles at runtime.
from __future__ import annotations

from collections.abc import Sequence
from datetime import datetime
from typing import TYPE_CHECKING, overload

import msgspec
from msgspec import UNSET, UnsetType

from luna.models._state import client
from luna.models.base import CDN, Model, Payload, snowflake_time

if TYPE_CHECKING:
    from luna.models.channel import Channel
    from luna.models.components import ActionRow, Component, LayoutComponent
    from luna.models.message import AllowedMentions, Embed, Message
    from luna.rest.route import File

__all__ = (
    "AvatarDecoration",
    "Collectibles",
    "Connection",
    "Nameplate",
    "PrimaryGuild",
    "User",
    "UserEditPayload",
)


class AvatarDecoration(Model, kw_only=True):
    """The frame drawn around an avatar; ``asset`` names it on the CDN."""

    asset: str
    sku_id: int | None = None


class Nameplate(Model, kw_only=True):
    """The backdrop behind a name in the member list; ``asset`` is a CDN folder ending in ``/``."""

    asset: str
    label: str = ""
    palette: str = ""
    sku_id: int | None = None


class Collectibles(Model, kw_only=True):
    nameplate: Nameplate | None = None


class PrimaryGuild(Model, kw_only=True):
    """The server tag a user shows next to their name."""

    identity_guild_id: int | None = None
    identity_enabled: bool | None = None
    tag: str | None = None
    badge: str | None = None


class User(Model, kw_only=True):
    id: int
    username: str = ""
    global_name: str | None = None
    discriminator: str = "0"
    avatar: str | None = None
    banner: str | None = None
    accent_color: int | None = None
    bot: bool = False
    system: bool = False
    public_flags: int = 0
    avatar_decoration_data: AvatarDecoration | None = None
    collectibles: Collectibles | None = None
    primary_guild: PrimaryGuild | None = None
    email: str | None = None
    """Only present for an OAuth2 token with the ``email`` scope."""

    @property
    def display_name(self) -> str:
        return self.global_name or self.username

    @property
    def mention(self) -> str:
        return f"<@{self.id}>"

    @property
    def created_at(self) -> datetime:
        return snowflake_time(self.id)

    def avatar_url(self, size: int = 1024) -> str:
        if self.avatar is None:
            index = (self.id >> 22) % 6
            return f"{CDN}/embed/avatars/{index}.png"
        ext = "gif" if self.avatar.startswith("a_") else "png"
        return f"{CDN}/avatars/{self.id}/{self.avatar}.{ext}?size={size}"

    async def fetch(self) -> User:
        return await client().get_user(self.id)

    async def create_dm(self) -> Channel:
        """Opens, or returns the existing, DM channel with this user."""
        return await client().create_dm(self.id)

    @overload
    async def send(
        self,
        content: str | None = None,
        *,
        embed: Embed | None = None,
        embeds: Sequence[Embed] = (),
        components: Sequence[ActionRow] = (),
        files: Sequence[File] = (),
        allowed_mentions: AllowedMentions | None = None,
    ) -> Message: ...
    @overload
    async def send(
        self,
        *,
        components: Sequence[LayoutComponent],
        files: Sequence[File] = (),
        allowed_mentions: AllowedMentions | None = None,
    ) -> Message: ...
    async def send(
        self,
        content: str | None = None,
        *,
        embed: Embed | None = None,
        embeds: Sequence[Embed] = (),
        components: Sequence[Component] = (),
        files: Sequence[File] = (),
        allowed_mentions: AllowedMentions | None = None,
    ) -> Message:
        """Sends the user a direct message. Fails if they share no guild with the bot or block DMs."""
        from luna.models.message import compose  # noqa: PLC0415 - message.py imports this module

        channel = await self.create_dm()
        payload = compose(content, embed=embed, embeds=embeds, components=components, allowed_mentions=allowed_mentions)
        return await client().send_message(channel.id, payload, files)


class UserEditPayload(Payload, kw_only=True):
    """Body of Modify Current User. Images are data URIs; see :func:`luna.models.data_uri`."""

    username: str | UnsetType = UNSET
    avatar: str | UnsetType | None = UNSET
    banner: str | UnsetType | None = UNSET


class Connection(Model, kw_only=True):
    """An account the user linked to Discord. Requires the ``connections`` OAuth2 scope."""

    id: str
    name: str
    type: str
    revoked: bool = False
    verified: bool = False
    friend_sync: bool = False
    show_activity: bool = False
    two_way_link: bool = False
    visibility: int = 0
    integrations: list[msgspec.Raw] = msgspec.field(default_factory=list[msgspec.Raw])
