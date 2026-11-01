"""Webhooks and the messages they send.

Routes that take a webhook token are sent without the bot token: the token in the path is
the credential. Templates start with ``/webhooks/{webhook_id}`` so the Rust core can stop
calling a webhook after it returned 404.
"""

from __future__ import annotations

from collections.abc import Sequence

from luna.models import (
    Message,
    MessagePayload,
    Webhook,
    WebhookCreatePayload,
    WebhookEditPayload,
    WebhookMessagePayload,
)
from luna.rest.route import File, Route
from luna.rest.transport import Transport, decoder, query

__all__ = ("WebhookEndpoints",)

_webhook = decoder(Webhook)
_webhooks = decoder(list[Webhook])
_message = decoder(Message)


class WebhookEndpoints(Transport):
    __slots__: tuple[str, ...] = ()

    async def create_webhook(
        self, channel_id: int, payload: WebhookCreatePayload, *, reason: str | None = None
    ) -> Webhook:
        route = Route.of("POST", "/channels/{channel_id}/webhooks", channel_id=channel_id)
        return _webhook.decode(await self.raw(route, json=payload, reason=reason))

    async def get_channel_webhooks(self, channel_id: int) -> list[Webhook]:
        route = Route.of("GET", "/channels/{channel_id}/webhooks", channel_id=channel_id)
        return _webhooks.decode(await self.raw(route))

    async def get_guild_webhooks(self, guild_id: int) -> list[Webhook]:
        route = Route.of("GET", "/guilds/{guild_id}/webhooks", guild_id=guild_id)
        return _webhooks.decode(await self.raw(route))

    async def get_webhook(self, webhook_id: int) -> Webhook:
        route = Route.of("GET", "/webhooks/{webhook_id}", webhook_id=webhook_id)
        return _webhook.decode(await self.raw(route))

    async def get_webhook_with_token(self, webhook_id: int, token: str) -> Webhook:
        route = _token_route("GET", webhook_id, token)
        return _webhook.decode(await self.raw(route, authenticated=False))

    async def edit_webhook(self, webhook_id: int, payload: WebhookEditPayload, *, reason: str | None = None) -> Webhook:
        route = Route.of("PATCH", "/webhooks/{webhook_id}", webhook_id=webhook_id)
        return _webhook.decode(await self.raw(route, json=payload, reason=reason))

    async def edit_webhook_with_token(
        self, webhook_id: int, token: str, payload: WebhookEditPayload, *, reason: str | None = None
    ) -> Webhook:
        """``channel_id`` is not accepted here; use :meth:`edit_webhook` to move a webhook."""
        route = _token_route("PATCH", webhook_id, token)
        return _webhook.decode(await self.raw(route, json=payload, reason=reason, authenticated=False))

    async def delete_webhook(self, webhook_id: int, *, reason: str | None = None) -> None:
        _ = await self.raw(Route.of("DELETE", "/webhooks/{webhook_id}", webhook_id=webhook_id), reason=reason)

    async def delete_webhook_with_token(self, webhook_id: int, token: str, *, reason: str | None = None) -> None:
        _ = await self.raw(_token_route("DELETE", webhook_id, token), reason=reason, authenticated=False)

    async def execute_webhook(
        self,
        webhook_id: int,
        token: str,
        payload: WebhookMessagePayload,
        files: Sequence[File] = (),
        *,
        wait: bool = True,
        thread_id: int | None = None,
        with_components: bool | None = None,
    ) -> Message | None:
        """Sends a message. With ``wait=False`` Discord does not confirm it and ``None`` is returned."""
        route = _token_route("POST", webhook_id, token)
        params = query(wait=wait, thread_id=thread_id, with_components=with_components)
        body = await self.raw(route, json=payload, files=files, query=params, authenticated=False)
        return _message.decode(body) if wait and body else None

    async def execute_slack_webhook(
        self, webhook_id: int, token: str, payload: bytes, *, thread_id: int | None = None, wait: bool | None = None
    ) -> None:
        """Forwards a JSON body in Slack's incoming webhook format."""
        route = Route.of(
            "POST", "/webhooks/{webhook_id}/{webhook_token}/slack", webhook_id=webhook_id, webhook_token=token
        )
        params = query(thread_id=thread_id, wait=wait)
        _ = await self.raw(route, json=payload, query=params, authenticated=False)

    async def execute_github_webhook(
        self,
        webhook_id: int,
        token: str,
        event: str,
        payload: bytes,
        *,
        thread_id: int | None = None,
        wait: bool | None = None,
    ) -> None:
        """Forwards a GitHub webhook delivery. ``event`` is its ``X-GitHub-Event`` header, e.g. ``push``."""
        route = Route.of(
            "POST", "/webhooks/{webhook_id}/{webhook_token}/github", webhook_id=webhook_id, webhook_token=token
        )
        params = query(thread_id=thread_id, wait=wait)
        headers = (("X-GitHub-Event", event),)
        _ = await self.raw(route, json=payload, query=params, headers=headers, authenticated=False)

    async def get_webhook_message(
        self, webhook_id: int, token: str, message_id: int, *, thread_id: int | None = None
    ) -> Message:
        route = _token_message_route("GET", webhook_id, token, message_id)
        return _message.decode(await self.raw(route, query=query(thread_id=thread_id), authenticated=False))

    async def edit_webhook_message(
        self,
        webhook_id: int,
        token: str,
        message_id: int,
        payload: MessagePayload,
        files: Sequence[File] = (),
        *,
        thread_id: int | None = None,
        with_components: bool | None = None,
    ) -> Message:
        route = _token_message_route("PATCH", webhook_id, token, message_id)
        params = query(thread_id=thread_id, with_components=with_components)
        body = await self.raw(route, json=payload, files=files, query=params, authenticated=False)
        return _message.decode(body)

    async def delete_webhook_message(
        self, webhook_id: int, token: str, message_id: int, *, thread_id: int | None = None
    ) -> None:
        route = _token_message_route("DELETE", webhook_id, token, message_id)
        _ = await self.raw(route, query=query(thread_id=thread_id), authenticated=False)


def _token_route(method: str, webhook_id: int, token: str) -> Route:
    return Route.of(method, "/webhooks/{webhook_id}/{webhook_token}", webhook_id=webhook_id, webhook_token=token)


def _token_message_route(method: str, webhook_id: int, token: str, message_id: int) -> Route:
    return Route.of(
        method,
        "/webhooks/{webhook_id}/{webhook_token}/messages/{message_id}",
        webhook_id=webhook_id,
        webhook_token=token,
        message_id=message_id,
    )
