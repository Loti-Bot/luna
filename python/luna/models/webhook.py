from __future__ import annotations

from collections.abc import Sequence
from typing import TYPE_CHECKING, overload

import msgspec
from msgspec import UNSET, UnsetType

from luna.models._state import client
from luna.models.base import Model, Payload, Snowflake, snowflake_id
from luna.models.components import ActionRow, Component, LayoutComponent
from luna.models.message import AllowedMentions, Embed, Message, MessagePayload, compose
from luna.models.user import User

if TYPE_CHECKING:
    from luna.rest.route import File

__all__ = ("Webhook", "WebhookCreatePayload", "WebhookEditPayload", "WebhookMessagePayload")


class Webhook(Model, kw_only=True):
    """``token`` is only present on incoming webhooks the current user can manage. Treat it
    as a credential: anyone holding it can post as the webhook."""

    id: int
    type: int
    guild_id: int | None = None
    channel_id: int | None = None
    user: User | None = None
    name: str | None = None
    avatar: str | None = None
    token: str | None = None
    application_id: int | None = None
    source_guild: msgspec.Raw | None = None
    source_channel: msgspec.Raw | None = None
    url: str | None = None

    def _token(self) -> str:
        if self.token is None:
            raise ValueError("this webhook has no token; only incoming webhooks the bot can manage carry one")
        return self.token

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
        username: str | UnsetType = UNSET,
        avatar_url: str | UnsetType = UNSET,
        thread: Snowflake | None = None,
        wait: bool = True,
    ) -> Message | None: ...
    @overload
    async def send(
        self,
        *,
        components: Sequence[LayoutComponent],
        files: Sequence[File] = (),
        allowed_mentions: AllowedMentions | None = None,
        username: str | UnsetType = UNSET,
        avatar_url: str | UnsetType = UNSET,
        thread: Snowflake | None = None,
        wait: bool = True,
    ) -> Message | None: ...
    async def send(
        self,
        content: str | None = None,
        *,
        embed: Embed | None = None,
        embeds: Sequence[Embed] = (),
        components: Sequence[Component] = (),
        files: Sequence[File] = (),
        allowed_mentions: AllowedMentions | None = None,
        username: str | UnsetType = UNSET,
        avatar_url: str | UnsetType = UNSET,
        thread: Snowflake | None = None,
        wait: bool = True,
    ) -> Message | None:
        """Posts through the webhook's token. With ``wait=False`` Discord does not confirm the
        message and ``None`` is returned."""
        base = compose(content, embed=embed, embeds=embeds, components=components, allowed_mentions=allowed_mentions)
        payload = WebhookMessagePayload(
            content=base.content,
            embeds=base.embeds,
            components=base.components,
            allowed_mentions=base.allowed_mentions,
            flags=base.flags,
            username=username,
            avatar_url=avatar_url,
        )
        return await client().execute_webhook(
            self.id,
            self._token(),
            payload,
            files,
            wait=wait,
            thread_id=snowflake_id(thread) if thread is not None else None,
        )

    async def edit(self, payload: WebhookEditPayload, *, reason: str | None = None) -> Webhook:
        return await client().edit_webhook(self.id, payload, reason=reason)

    async def delete(self, *, reason: str | None = None) -> None:
        await client().delete_webhook(self.id, reason=reason)


class WebhookCreatePayload(Payload, kw_only=True):
    name: str
    avatar: str | UnsetType | None = UNSET


class WebhookEditPayload(Payload, kw_only=True):
    """``channel_id`` cannot be changed through the token-authenticated endpoint."""

    name: str | UnsetType = UNSET
    avatar: str | UnsetType | None = UNSET
    channel_id: int | UnsetType = UNSET


class WebhookMessagePayload(MessagePayload, kw_only=True):
    """Body of Execute Webhook. ``thread_name`` and ``applied_tags`` create a forum post."""

    username: str | UnsetType = UNSET
    avatar_url: str | UnsetType = UNSET
    thread_name: str | UnsetType = UNSET
    applied_tags: list[int] | UnsetType = UNSET
