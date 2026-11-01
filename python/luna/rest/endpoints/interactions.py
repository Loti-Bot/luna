"""Interaction responses and follow-ups.

The interaction token in the path is the credential, so no ``Authorization`` header is sent.
The template parameter names matter: the Rust core exempts ``/interactions/...`` and
``/webhooks/{application_id}/{interaction_token}...`` from the global rate limit.
"""

from __future__ import annotations

from collections.abc import Sequence

from luna.models import InteractionResponse, Message, MessagePayload, Model
from luna.rest.route import File, Route
from luna.rest.transport import Transport, decoder

__all__ = ("InteractionEndpoints",)


class _CallbackResource(Model):
    type: int
    message: Message | None = None


class _CallbackResponse(Model):
    resource: _CallbackResource | None = None


_callback = decoder(_CallbackResponse)
_message = decoder(Message)


class InteractionEndpoints(Transport):
    __slots__: tuple[str, ...] = ()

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

    async def get_original_response(self, application_id: int, token: str) -> Message:
        return _message.decode(await self.raw(_original_route("GET", application_id, token), authenticated=False))

    async def edit_original_response(
        self, application_id: int, token: str, payload: MessagePayload, files: Sequence[File] = ()
    ) -> Message:
        route = _original_route("PATCH", application_id, token)
        return _message.decode(await self.raw(route, json=payload, files=files, authenticated=False))

    async def delete_original_response(self, application_id: int, token: str) -> None:
        _ = await self.raw(_original_route("DELETE", application_id, token), authenticated=False)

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

    async def get_followup(self, application_id: int, token: str, message_id: int) -> Message:
        route = _followup_route("GET", application_id, token, message_id)
        return _message.decode(await self.raw(route, authenticated=False))

    async def edit_followup(
        self, application_id: int, token: str, message_id: int, payload: MessagePayload, files: Sequence[File] = ()
    ) -> Message:
        route = _followup_route("PATCH", application_id, token, message_id)
        return _message.decode(await self.raw(route, json=payload, files=files, authenticated=False))

    async def delete_followup(self, application_id: int, token: str, message_id: int) -> None:
        _ = await self.raw(_followup_route("DELETE", application_id, token, message_id), authenticated=False)


def _original_route(method: str, application_id: int, token: str) -> Route:
    return Route.of(
        method,
        "/webhooks/{application_id}/{interaction_token}/messages/@original",
        application_id=application_id,
        interaction_token=token,
    )


def _followup_route(method: str, application_id: int, token: str, message_id: int) -> Route:
    return Route.of(
        method,
        "/webhooks/{application_id}/{interaction_token}/messages/{message_id}",
        application_id=application_id,
        interaction_token=token,
        message_id=message_id,
    )
