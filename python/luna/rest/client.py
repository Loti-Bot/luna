"""Typed REST calls. Rate limiting, retries and the invalid request guard run in Rust."""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass

import msgspec

from luna._native import RestClient, RestStats
from luna.errors import http_error
from luna.models import (
    Application,
    ApplicationCommand,
    GatewayBot,
    InteractionResponse,
    Member,
    Message,
    MessagePayload,
    Model,
    PartialChannel,
    User,
)

__all__ = ("File", "HTTPClient", "Route")

type Param = int | str


@dataclass(frozen=True, slots=True)
class Route:
    """A request target. ``template`` uses ``{name}`` placeholders filled from ``params``.

    Parameter values are percent-encoded in Rust, so user input such as emoji names or
    search terms cannot change which endpoint is called.
    """

    method: str
    template: str
    params: tuple[tuple[str, str], ...] = ()

    @classmethod
    def of(cls, method: str, template: str, **params: Param) -> Route:
        return cls(method, template, tuple((k, str(v)) for k, v in params.items()))


@dataclass(frozen=True, slots=True)
class File:
    filename: str
    data: bytes
    content_type: str | None = None


_encoder = msgspec.json.Encoder()


def _decoder[T](kind: type[T]) -> msgspec.json.Decoder[T]:
    return msgspec.json.Decoder(kind, strict=False)


_message = _decoder(Message)
_user = _decoder(User)
_member = _decoder(Member)
_channel = _decoder(PartialChannel)
_gateway_bot = _decoder(GatewayBot)
_application = _decoder(Application)
_commands = _decoder(list[ApplicationCommand])


class HTTPClient:
    __slots__: tuple[str, ...] = ("_native",)

    _native: RestClient

    def __init__(self, native: RestClient) -> None:
        self._native = native

    @property
    def native(self) -> RestClient:
        return self._native

    def stats(self) -> RestStats:
        return self._native.stats()

    async def raw(
        self,
        route: Route,
        *,
        json: msgspec.Struct | Sequence[msgspec.Struct] | None = None,
        query: Sequence[tuple[str, str]] = (),
        files: Sequence[File] = (),
        reason: str | None = None,
        authenticated: bool = True,
    ) -> bytes:
        """Sends a request and returns the body of a 2xx response; raises otherwise."""
        body = _encoder.encode(json) if json is not None else None
        response = await self._native.request(
            route.method,
            route.template,
            route.params,
            query=query,
            json=body,
            files=[(f.filename, f.data, f.content_type) for f in files],
            reason=reason,
            authenticated=authenticated,
        )
        if 200 <= response.status < 300:  # noqa: PLR2004
            return response.body
        raise http_error(response.status, response.body, response.retry_after)

    async def get_gateway_bot(self) -> GatewayBot:
        return _gateway_bot.decode(await self.raw(Route.of("GET", "/gateway/bot")))

    async def get_current_application(self) -> Application:
        return _application.decode(await self.raw(Route.of("GET", "/applications/@me")))

    async def get_current_user(self) -> User:
        return _user.decode(await self.raw(Route.of("GET", "/users/@me")))

    async def get_user(self, user_id: int) -> User:
        return _user.decode(await self.raw(Route.of("GET", "/users/{user_id}", user_id=user_id)))

    async def get_member(self, guild_id: int, user_id: int) -> Member:
        route = Route.of("GET", "/guilds/{guild_id}/members/{user_id}", guild_id=guild_id, user_id=user_id)
        return _member.decode(await self.raw(route))

    async def get_channel(self, channel_id: int) -> PartialChannel:
        return _channel.decode(await self.raw(Route.of("GET", "/channels/{channel_id}", channel_id=channel_id)))

    async def create_dm(self, user_id: int) -> PartialChannel:
        payload = _DMPayload(recipient_id=user_id)
        return _channel.decode(await self.raw(Route.of("POST", "/users/@me/channels"), json=payload))

    async def send_message(self, channel_id: int, payload: MessagePayload, files: Sequence[File] = ()) -> Message:
        route = Route.of("POST", "/channels/{channel_id}/messages", channel_id=channel_id)
        return _message.decode(await self.raw(route, json=payload, files=files))

    async def edit_message(self, channel_id: int, message_id: int, payload: MessagePayload) -> Message:
        route = Route.of(
            "PATCH", "/channels/{channel_id}/messages/{message_id}", channel_id=channel_id, message_id=message_id
        )
        return _message.decode(await self.raw(route, json=payload))

    async def delete_message(self, channel_id: int, message_id: int, *, reason: str | None = None) -> None:
        route = Route.of(
            "DELETE", "/channels/{channel_id}/messages/{message_id}", channel_id=channel_id, message_id=message_id
        )
        _ = await self.raw(route, reason=reason)

    async def add_reaction(self, channel_id: int, message_id: int, emoji: str) -> None:
        route = Route.of(
            "PUT",
            "/channels/{channel_id}/messages/{message_id}/reactions/{emoji}/@me",
            channel_id=channel_id,
            message_id=message_id,
            emoji=emoji,
        )
        _ = await self.raw(route)

    async def trigger_typing(self, channel_id: int) -> None:
        _ = await self.raw(Route.of("POST", "/channels/{channel_id}/typing", channel_id=channel_id))

    async def create_interaction_response(
        self,
        interaction_id: int,
        token: str,
        response: InteractionResponse,
        files: Sequence[File] = (),
    ) -> Message | None:
        """Responds to an interaction and returns the created message, if the response made one."""
        route = Route.of(
            "POST",
            "/interactions/{interaction_id}/{interaction_token}/callback",
            interaction_id=interaction_id,
            interaction_token=token,
        )
        body = await self.raw(
            route, json=response, files=files, query=(("with_response", "true"),), authenticated=False
        )
        if not body:
            return None
        resource = _callback.decode(body).resource
        return resource.message if resource is not None else None

    async def edit_original_response(
        self, application_id: int, token: str, payload: MessagePayload, files: Sequence[File] = ()
    ) -> Message:
        route = Route.of(
            "PATCH",
            "/webhooks/{application_id}/{interaction_token}/messages/@original",
            application_id=application_id,
            interaction_token=token,
        )
        return _message.decode(await self.raw(route, json=payload, files=files, authenticated=False))

    async def create_followup(
        self, application_id: int, token: str, payload: MessagePayload, files: Sequence[File] = ()
    ) -> Message:
        route = Route.of(
            "POST",
            "/webhooks/{application_id}/{interaction_token}",
            application_id=application_id,
            interaction_token=token,
        )
        return _message.decode(await self.raw(route, json=payload, files=files, authenticated=False))

    async def get_commands(self, application_id: int, guild_id: int | None = None) -> list[ApplicationCommand]:
        return _commands.decode(await self.raw(_commands_route("GET", application_id, guild_id)))

    async def bulk_overwrite_commands(
        self, application_id: int, commands: Sequence[msgspec.Struct], guild_id: int | None = None
    ) -> list[ApplicationCommand]:
        route = _commands_route("PUT", application_id, guild_id)
        return _commands.decode(await self.raw(route, json=list(commands)))


class _DMPayload(msgspec.Struct):
    recipient_id: int


class _CallbackResource(Model):
    type: int
    message: Message | None = None


class _CallbackResponse(Model):
    resource: _CallbackResource | None = None


_callback = _decoder(_CallbackResponse)


def _commands_route(method: str, application_id: int, guild_id: int | None) -> Route:
    if guild_id is None:
        return Route.of(method, "/applications/{application_id}/commands", application_id=application_id)
    return Route.of(
        method,
        "/applications/{application_id}/guilds/{guild_id}/commands",
        application_id=application_id,
        guild_id=guild_id,
    )
