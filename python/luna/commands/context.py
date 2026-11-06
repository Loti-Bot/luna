"""One context type for prefix and slash invocations.

``send`` does the right thing for either source: a channel message for prefix commands; the
initial response, an edit of a deferred response, or a follow-up for interactions. It always
returns the created :class:`~luna.models.Message`.
"""

from __future__ import annotations

import contextlib
from collections.abc import Sequence
from typing import Literal, Protocol, overload

from luna._native import Cache
from luna.errors import HTTPException
from luna.models import (
    UNSET,
    ActionRow,
    AllowedMentions,
    Component,
    Embed,
    Interaction,
    InteractionResponse,
    LayoutComponent,
    Member,
    Message,
    MessagePayload,
    MessageReference,
    User,
)
from luna.models.message import compose
from luna.models.permissions import Permissions
from luna.rest import File, HTTPClient

__all__ = ("BotLike", "CommandInfo", "Context")

EPHEMERAL = 1 << 6
_RESPONSE_MESSAGE = 4
_RESPONSE_DEFERRED = 5
_ALL_PERMISSIONS = Permissions(sum(p.value for p in Permissions))


class CommandInfo(Protocol):
    """The parts of a command a context exposes; :class:`~luna.commands.Command` satisfies it."""

    @property
    def name(self) -> str: ...

    @property
    def qualified_name(self) -> str: ...

    @property
    def description(self) -> str: ...


class BotLike(Protocol):
    """What a context needs from the bot. :class:`luna.Bot` satisfies it."""

    @property
    def rest(self) -> HTTPClient: ...

    @property
    def cache(self) -> Cache: ...

    @property
    def application_id(self) -> int: ...

    @property
    def owner_ids(self) -> frozenset[int]: ...

    @property
    def allowed_mentions(self) -> AllowedMentions: ...


class Context[BotT: BotLike]:
    __slots__: tuple[str, ...] = (
        "_bot",
        "_deferred",
        "_responded",
        "author",
        "channel_id",
        "command",
        "guild_id",
        "interaction",
        "invoked_with",
        "kind",
        "member",
        "message",
        "prefix",
    )

    _bot: BotT
    command: CommandInfo
    kind: Literal["prefix", "slash"]
    author: User
    member: Member | None
    guild_id: int | None
    channel_id: int
    message: Message | None
    interaction: Interaction | None
    prefix: str
    invoked_with: str
    _responded: bool
    _deferred: bool

    def __init__(
        self,
        bot: BotT,
        command: CommandInfo,
        *,
        kind: Literal["prefix", "slash"],
        author: User,
        member: Member | None,
        guild_id: int | None,
        channel_id: int,
        message: Message | None = None,
        interaction: Interaction | None = None,
        prefix: str = "/",
        invoked_with: str = "",
    ) -> None:
        self._bot = bot
        self.command = command
        self.kind = kind
        self.author = author
        self.member = member
        self.guild_id = guild_id
        self.channel_id = channel_id
        self.message = message
        self.interaction = interaction
        self.prefix = prefix
        self.invoked_with = invoked_with or command.name
        self._responded = False
        self._deferred = False

    @property
    def bot(self) -> BotT:
        return self._bot

    @property
    def cache(self) -> Cache:
        return self._bot.cache

    @property
    def responded(self) -> bool:
        return self._responded

    @property
    def in_guild(self) -> bool:
        return self.guild_id is not None

    @property
    def permissions(self) -> Permissions:
        """The author's permissions in this channel.

        Interactions carry permissions computed by Discord. Prefix commands compute them from
        the cache, and get no permissions if the guild, member, roles or channel are not
        cached, so permission checks fail closed. In DMs only the basic messaging permissions
        apply.
        """
        if self.guild_id is None:
            return Permissions.direct_message()
        if self.member is not None and self.member.permissions is not None:
            return Permissions(self.member.permissions)
        computed = self.cache.member_permissions(self.guild_id, self.author.id, self.channel_id)
        return Permissions(computed & _ALL_PERMISSIONS.value) if computed is not None else Permissions(0)

    @property
    def bot_permissions(self) -> Permissions:
        if self.interaction is not None:
            return Permissions(self.interaction.app_permissions & _ALL_PERMISSIONS.value)
        me = self.cache.current_user()
        if self.guild_id is None or me is None:
            return Permissions(0)
        computed = self.cache.member_permissions(self.guild_id, me.id, self.channel_id)
        return Permissions(computed & _ALL_PERMISSIONS.value) if computed is not None else Permissions(0)

    def _payload(
        self,
        content: str | None,
        embeds: Sequence[Embed],
        components: Sequence[Component],
        allowed_mentions: AllowedMentions | None,
        *,
        ephemeral: bool,
        tts: bool,
    ) -> MessagePayload:
        return compose(
            content,
            embeds=embeds,
            components=components,
            allowed_mentions=allowed_mentions or self._bot.allowed_mentions,
            flags=EPHEMERAL if ephemeral and self.interaction is not None else UNSET,
            tts=tts,
        )

    @overload
    async def send(
        self,
        content: str | None = None,
        *,
        embed: Embed | None = None,
        embeds: Sequence[Embed] = (),
        components: Sequence[ActionRow] = (),
        files: Sequence[File] = (),
        ephemeral: bool = False,
        allowed_mentions: AllowedMentions | None = None,
        reply: bool = False,
        tts: bool = False,
    ) -> Message: ...
    @overload
    async def send(
        self,
        *,
        components: Sequence[LayoutComponent],
        files: Sequence[File] = (),
        ephemeral: bool = False,
        allowed_mentions: AllowedMentions | None = None,
        reply: bool = False,
        tts: bool = False,
    ) -> Message: ...
    async def send(
        self,
        content: str | None = None,
        *,
        embed: Embed | None = None,
        embeds: Sequence[Embed] = (),
        components: Sequence[Component] = (),
        files: Sequence[File] = (),
        ephemeral: bool = False,
        allowed_mentions: AllowedMentions | None = None,
        reply: bool = False,
        tts: bool = False,
    ) -> Message:
        """Sends a message. ``ephemeral`` only applies to interactions.

        Text and embeds go with classic action rows; layout components (Components v2) replace
        them, which the overloads enforce. Mentions default to the bot's ``allowed_mentions``,
        which does not ping ``@everyone`` or roles, so echoing user input cannot mass-mention.
        """
        all_embeds = [embed, *embeds] if embed is not None else list(embeds)
        payload = self._payload(content, all_embeds, components, allowed_mentions, ephemeral=ephemeral, tts=tts)
        rest = self._bot.rest
        if self.interaction is None:
            if reply and self.message is not None:
                payload.message_reference = MessageReference(message_id=self.message.id, channel_id=self.channel_id)
            return await rest.send_message(self.channel_id, payload, files)

        interaction = self.interaction
        if self._responded:
            return await rest.create_followup(interaction.application_id, interaction.token, payload, files)
        if self._deferred:
            self._responded = True
            return await rest.edit_original_response(interaction.application_id, interaction.token, payload, files)
        response = InteractionResponse(type=_RESPONSE_MESSAGE, data=payload)
        created = await rest.create_interaction_response(interaction.id, interaction.token, response, files)
        self._responded = True
        if created is None:
            return await rest.edit_original_response(interaction.application_id, interaction.token, MessagePayload())
        return created

    async def reply(
        self, content: str | None = None, *, embed: Embed | None = None, ephemeral: bool = False
    ) -> Message:
        return await self.send(content, embed=embed, ephemeral=ephemeral, reply=True)

    async def defer(self, *, ephemeral: bool = False) -> None:
        """Acknowledges an interaction so it can take up to 15 minutes; shows typing for prefix commands."""
        if self.interaction is None:
            # Typing is only a hint; a channel that denies it must not fail the command.
            with contextlib.suppress(HTTPException):
                await self._bot.rest.trigger_typing(self.channel_id)
            return
        if self._deferred or self._responded:
            return
        data = MessagePayload(flags=EPHEMERAL) if ephemeral else UNSET
        response = InteractionResponse(type=_RESPONSE_DEFERRED, data=data)
        _ = await self._bot.rest.create_interaction_response(self.interaction.id, self.interaction.token, response)
        self._deferred = True
