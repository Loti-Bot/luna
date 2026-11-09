from __future__ import annotations

from collections.abc import Sequence
from typing import TYPE_CHECKING, ClassVar, overload

import msgspec
from msgspec import UNSET, UnsetType

from luna.models._state import client
from luna.models.base import Model, Payload
from luna.models.channel import PartialChannel
from luna.models.components import ActionRow, Component, LayoutComponent
from luna.models.member import Member
from luna.models.message import (
    EPHEMERAL,
    AllowedMentions,
    Attachment,
    Embed,
    Message,
    MessagePayload,
    compose,
    compose_edit,
)
from luna.models.role import Role
from luna.models.user import User

if TYPE_CHECKING:
    from luna.rest.route import File

__all__ = (
    "Interaction",
    "InteractionData",
    "InteractionOption",
    "InteractionResponse",
    "ModalPayload",
    "Resolved",
    "SubmittedComponent",
)


_RESPONSE_MESSAGE = 4
_RESPONSE_DEFERRED = 5
_RESPONSE_DEFERRED_UPDATE = 6
_RESPONSE_UPDATE_MESSAGE = 7
_RESPONSE_MODAL = 9
_MAX_MODAL_COMPONENTS = 5


class ModalPayload(Payload, kw_only=True):
    """A modal: its id, title and inputs, usually :class:`~luna.models.Label` components around text inputs."""

    custom_id: str
    title: str
    components: list[Component]


class InteractionResponse(Payload, kw_only=True):
    type: int
    data: MessagePayload | ModalPayload | UnsetType = UNSET


class SubmittedComponent(Model, kw_only=True):
    """One component of a submitted modal as Discord sends it back: a label or row around an input."""

    type: int
    id: int | None = None
    custom_id: str | None = None
    value: str | bool | None = None
    """What was typed into a text input, or picked in a radio group; ``True`` or ``False`` for a checkbox."""
    values: list[str] = msgspec.field(default_factory=list[str])
    """What was picked in a select."""
    component: SubmittedComponent | None = None
    """The input inside a :class:`~luna.models.Label`."""
    components: list[SubmittedComponent] = msgspec.field(default_factory=list["SubmittedComponent"])
    """The inputs inside an action row."""

    def inputs(self) -> list[SubmittedComponent]:
        """This component, if it is an input, and every input nested in it."""
        found: list[SubmittedComponent] = [self] if self.custom_id is not None else []
        if self.component is not None:
            found.extend(self.component.inputs())
        for child in self.components:
            found.extend(child.inputs())
        return found


class Resolved(Model, kw_only=True):
    users: dict[int, User] = msgspec.field(default_factory=dict[int, User])
    members: dict[int, Member] = msgspec.field(default_factory=dict[int, Member])
    roles: dict[int, Role] = msgspec.field(default_factory=dict[int, Role])
    channels: dict[int, PartialChannel] = msgspec.field(default_factory=dict[int, PartialChannel])
    attachments: dict[int, Attachment] = msgspec.field(default_factory=dict[int, Attachment])
    messages: dict[int, Message] = msgspec.field(default_factory=dict[int, Message])
    """The message a message menu was used on."""


class InteractionOption(Model, kw_only=True):
    name: str
    type: int
    value: str | int | float | bool | None = None
    options: list[InteractionOption] = msgspec.field(default_factory=list["InteractionOption"])
    focused: bool = False


class InteractionData(Model, kw_only=True):
    id: int | None = None
    name: str = ""
    type: int | None = None
    options: list[InteractionOption] = msgspec.field(default_factory=list[InteractionOption])
    resolved: Resolved | None = None
    target_id: int | None = None
    custom_id: str | None = None
    component_type: int | None = None
    values: list[str] = msgspec.field(default_factory=list[str])
    components: list[SubmittedComponent] = msgspec.field(default_factory=list[SubmittedComponent])
    """A submitted modal's inputs; :meth:`Interaction.modal_values` reads them by ``custom_id``."""


def submitted_value(field: SubmittedComponent) -> str | list[str]:
    """A checkbox as ``"true"`` or ``"false"``, a text input or radio group as its text, a select as its picks."""
    if isinstance(field.value, bool):
        return "true" if field.value else "false"
    return field.value if field.value is not None else list(field.values)


class Interaction(Model, kw_only=True):
    PING: ClassVar[int] = 1
    APPLICATION_COMMAND: ClassVar[int] = 2
    MESSAGE_COMPONENT: ClassVar[int] = 3
    AUTOCOMPLETE: ClassVar[int] = 4
    MODAL_SUBMIT: ClassVar[int] = 5

    id: int
    application_id: int
    type: int
    token: str
    data: InteractionData | None = None
    guild_id: int | None = None
    channel_id: int | None = None
    member: Member | None = None
    user: User | None = None
    message: Message | None = None
    locale: str | None = None
    guild_locale: str | None = None
    app_permissions: int = 0

    def __post_init__(self) -> None:
        if self.member is not None and self.member.guild_id is None:
            self.member.guild_id = self.guild_id
        resolved = self.data.resolved if self.data is not None else None
        if resolved is not None and self.guild_id is not None:
            for user_id, member in resolved.members.items():
                member.guild_id = self.guild_id
                if member.user is None:
                    member.user = resolved.users.get(user_id)
            for role in resolved.roles.values():
                role.guild_id = self.guild_id
            for message in resolved.messages.values():
                message.guild_id = message.guild_id or self.guild_id

    @property
    def author(self) -> User | None:
        if self.member is not None and self.member.user is not None:
            return self.member.user
        return self.user

    @overload
    async def respond(
        self,
        content: str | None = None,
        *,
        embed: Embed | None = None,
        embeds: Sequence[Embed] = (),
        components: Sequence[ActionRow] = (),
        files: Sequence[File] = (),
        allowed_mentions: AllowedMentions | None = None,
        ephemeral: bool = False,
        tts: bool = False,
    ) -> Message | None: ...
    @overload
    async def respond(
        self,
        *,
        components: Sequence[LayoutComponent],
        files: Sequence[File] = (),
        allowed_mentions: AllowedMentions | None = None,
        ephemeral: bool = False,
        tts: bool = False,
    ) -> Message | None: ...
    async def respond(
        self,
        content: str | None = None,
        *,
        embed: Embed | None = None,
        embeds: Sequence[Embed] = (),
        components: Sequence[Component] = (),
        files: Sequence[File] = (),
        allowed_mentions: AllowedMentions | None = None,
        ephemeral: bool = False,
        tts: bool = False,
    ) -> Message | None:
        """The initial response. It must be sent within 3 seconds; use :meth:`defer` for slow work.

        Each interaction takes exactly one response; send further messages with :meth:`followup`.
        """
        payload = compose(
            content,
            embed=embed,
            embeds=embeds,
            components=components,
            allowed_mentions=allowed_mentions,
            tts=tts,
            flags=EPHEMERAL if ephemeral else UNSET,
        )
        response = InteractionResponse(type=_RESPONSE_MESSAGE, data=payload)
        return await client().create_interaction_response(self.id, self.token, response, files)

    async def show_modal(self, custom_id: str, title: str, components: Sequence[Component]) -> None:
        """Opens a modal as the initial response. Its submission arrives as a ``MODAL_SUBMIT`` interaction
        with the same ``custom_id``; read the inputs with :meth:`modal_values`.

        Discord allows at most five top-level components, and no modal in reply to a modal submission.
        """
        if len(components) > _MAX_MODAL_COMPONENTS:
            raise ValueError(f"a modal holds at most {_MAX_MODAL_COMPONENTS} components")
        data = ModalPayload(custom_id=custom_id, title=title[:45], components=list(components))
        response = InteractionResponse(type=_RESPONSE_MODAL, data=data)
        _ = await client().create_interaction_response(self.id, self.token, response)

    def modal_values(self) -> dict[str, str | list[str]]:
        """A submitted modal's inputs by ``custom_id``: the text typed, or the values picked in a select."""
        if self.data is None:
            return {}
        found: dict[str, str | list[str]] = {}
        for top in self.data.components:
            for field in top.inputs():
                if field.custom_id is not None:
                    found[field.custom_id] = submitted_value(field)
        return found

    async def defer(self, *, ephemeral: bool = False) -> None:
        """Acknowledges the interaction so the response can take up to 15 minutes. Finish with
        :meth:`edit_response`."""
        data = MessagePayload(flags=EPHEMERAL) if ephemeral else UNSET
        response = InteractionResponse(type=_RESPONSE_DEFERRED, data=data)
        _ = await client().create_interaction_response(self.id, self.token, response)

    async def defer_update(self) -> None:
        """Acknowledges a component interaction without changing or sending a message."""
        response = InteractionResponse(type=_RESPONSE_DEFERRED_UPDATE)
        _ = await client().create_interaction_response(self.id, self.token, response)

    @overload
    async def update_message(
        self,
        content: str | None = None,
        *,
        embed: Embed | None = None,
        embeds: Sequence[Embed] = (),
        components: Sequence[ActionRow] = (),
        files: Sequence[File] = (),
        allowed_mentions: AllowedMentions | None = None,
    ) -> Message | None: ...
    @overload
    async def update_message(
        self,
        *,
        components: Sequence[LayoutComponent],
        files: Sequence[File] = (),
        allowed_mentions: AllowedMentions | None = None,
    ) -> Message | None: ...
    async def update_message(
        self,
        content: str | None = None,
        *,
        embed: Embed | None = None,
        embeds: Sequence[Embed] = (),
        components: Sequence[Component] = (),
        files: Sequence[File] = (),
        allowed_mentions: AllowedMentions | None = None,
    ) -> Message | None:
        """Responds to a component interaction by editing the message the component is on."""
        payload = compose(content, embed=embed, embeds=embeds, components=components, allowed_mentions=allowed_mentions)
        response = InteractionResponse(type=_RESPONSE_UPDATE_MESSAGE, data=payload)
        return await client().create_interaction_response(self.id, self.token, response, files)

    @overload
    async def followup(
        self,
        content: str | None = None,
        *,
        embed: Embed | None = None,
        embeds: Sequence[Embed] = (),
        components: Sequence[ActionRow] = (),
        files: Sequence[File] = (),
        allowed_mentions: AllowedMentions | None = None,
        ephemeral: bool = False,
    ) -> Message: ...
    @overload
    async def followup(
        self,
        *,
        components: Sequence[LayoutComponent],
        files: Sequence[File] = (),
        allowed_mentions: AllowedMentions | None = None,
        ephemeral: bool = False,
    ) -> Message: ...
    async def followup(
        self,
        content: str | None = None,
        *,
        embed: Embed | None = None,
        embeds: Sequence[Embed] = (),
        components: Sequence[Component] = (),
        files: Sequence[File] = (),
        allowed_mentions: AllowedMentions | None = None,
        ephemeral: bool = False,
    ) -> Message:
        """Sends another message after the initial response, for up to 15 minutes."""
        payload = compose(
            content,
            embed=embed,
            embeds=embeds,
            components=components,
            allowed_mentions=allowed_mentions,
            flags=EPHEMERAL if ephemeral else UNSET,
        )
        return await client().create_followup(self.application_id, self.token, payload, files)

    async def fetch_response(self) -> Message:
        return await client().get_original_response(self.application_id, self.token)

    @overload
    async def edit_response(
        self,
        content: str | UnsetType | None = UNSET,
        *,
        embeds: Sequence[Embed] | UnsetType = UNSET,
        components: Sequence[ActionRow] | UnsetType = UNSET,
        files: Sequence[File] = (),
        allowed_mentions: AllowedMentions | UnsetType = UNSET,
    ) -> Message: ...
    @overload
    async def edit_response(
        self,
        *,
        components: Sequence[LayoutComponent],
        files: Sequence[File] = (),
        allowed_mentions: AllowedMentions | UnsetType = UNSET,
    ) -> Message: ...
    async def edit_response(
        self,
        content: str | UnsetType | None = UNSET,
        *,
        embeds: Sequence[Embed] | UnsetType = UNSET,
        components: Sequence[Component] | UnsetType = UNSET,
        files: Sequence[File] = (),
        allowed_mentions: AllowedMentions | UnsetType = UNSET,
    ) -> Message:
        """Edits the initial response, or fills it in after :meth:`defer`. Arguments left out are unchanged."""
        payload = compose_edit(content, embeds=embeds, components=components, allowed_mentions=allowed_mentions)
        return await client().edit_original_response(self.application_id, self.token, payload, files)

    async def delete_response(self) -> None:
        await client().delete_original_response(self.application_id, self.token)
