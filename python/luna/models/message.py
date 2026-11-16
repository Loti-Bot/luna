# pyright: reportImportCycles=false
# Model methods return and build higher-level resources (User.send returns a Message);
# those imports are type-only or deferred into the method, so nothing cycles at runtime.
from __future__ import annotations

from collections.abc import Sequence
from datetime import datetime
from typing import TYPE_CHECKING, Literal, overload

import msgspec
from msgspec import UNSET, UnsetType

from luna.models._state import binding, client
from luna.models.base import Model, Payload, Snowflake, snowflake_id
from luna.models.channel import Channel, PartialChannel, ThreadMember
from luna.models.components import IS_COMPONENTS_V2, ActionRow, Component, LayoutComponent, needs_components_v2
from luna.models.expressions import PartialEmoji, StickerItem
from luna.models.member import Member
from luna.models.user import User

if TYPE_CHECKING:
    from luna.rest.route import File

__all__ = (
    "EPHEMERAL",
    "AllowedMentions",
    "Attachment",
    "AttachmentPayload",
    "Embed",
    "EmbedAuthor",
    "EmbedField",
    "EmbedFooter",
    "EmbedImage",
    "ForwardedMessage",
    "Message",
    "MessagePayload",
    "MessagePin",
    "MessageReference",
    "MessageSearch",
    "MessageSnapshot",
    "PinList",
    "Poll",
    "PollAnswer",
    "PollAnswerCount",
    "PollAnswerPayload",
    "PollCreatePayload",
    "PollMedia",
    "PollResults",
    "Reaction",
    "ReactionCounts",
    "compose",
    "compose_edit",
)

EPHEMERAL = 1 << 6
"""Message flag: only the user who triggered the interaction sees the message."""


class Attachment(Model, kw_only=True):
    id: int
    filename: str
    size: int = 0
    url: str = ""
    proxy_url: str = ""
    content_type: str | None = None
    width: int | None = None
    height: int | None = None
    ephemeral: bool = False


class EmbedFooter(Payload, kw_only=True):
    text: str
    icon_url: str | UnsetType = UNSET


class EmbedImage(Payload, kw_only=True):
    url: str


class EmbedAuthor(Payload, kw_only=True):
    name: str
    url: str | UnsetType = UNSET
    icon_url: str | UnsetType = UNSET


class EmbedField(Payload, kw_only=True):
    name: str
    value: str
    inline: bool = False


class Embed(Payload, kw_only=True):
    title: str | UnsetType = UNSET
    description: str | UnsetType = UNSET
    url: str | UnsetType = UNSET
    timestamp: datetime | UnsetType = UNSET
    color: int | UnsetType = UNSET
    footer: EmbedFooter | UnsetType = UNSET
    image: EmbedImage | UnsetType = UNSET
    thumbnail: EmbedImage | UnsetType = UNSET
    author: EmbedAuthor | UnsetType = UNSET
    fields: list[EmbedField] = msgspec.field(default_factory=list[EmbedField])

    def add_field(self, name: str, value: str, *, inline: bool = False) -> Embed:
        self.fields.append(EmbedField(name=name, value=value, inline=inline))
        return self


class MessageReference(Payload, kw_only=True):
    """Sent to reply to (``type`` 0) or forward (``type`` 1) a message; also received on messages.

    Received references from channel follows carry no ``message_id``.
    """

    type: int = 0
    message_id: int | UnsetType = UNSET
    channel_id: int | UnsetType = UNSET
    guild_id: int | UnsetType = UNSET
    fail_if_not_exists: bool = False


class ReactionCounts(Model, kw_only=True):
    burst: int = 0
    normal: int = 0


class Reaction(Model, kw_only=True):
    emoji: PartialEmoji
    count: int = 0
    count_details: ReactionCounts | None = None
    me: bool = False
    me_burst: bool = False
    burst_colors: list[str] = msgspec.field(default_factory=list[str])


class PollMedia(Model, kw_only=True):
    text: str | UnsetType = UNSET
    emoji: PartialEmoji | UnsetType = UNSET


class PollAnswer(Model, kw_only=True):
    answer_id: int
    poll_media: PollMedia


class PollAnswerCount(Model, kw_only=True):
    id: int
    count: int = 0
    me_voted: bool = False


class PollResults(Model, kw_only=True):
    is_finalized: bool = False
    answer_counts: list[PollAnswerCount] = msgspec.field(default_factory=list[PollAnswerCount])


class Poll(Model, kw_only=True):
    question: PollMedia
    answers: list[PollAnswer] = msgspec.field(default_factory=list[PollAnswer])
    expiry: datetime | None = None
    allow_multiselect: bool = False
    layout_type: int = 1
    results: PollResults | None = None


class PollAnswerPayload(Payload, kw_only=True):
    poll_media: PollMedia


class PollCreatePayload(Payload, kw_only=True):
    """``duration`` is in hours, up to 768 (32 days)."""

    question: PollMedia
    answers: list[PollAnswerPayload]
    duration: int | UnsetType = UNSET
    allow_multiselect: bool | UnsetType = UNSET
    layout_type: int | UnsetType = UNSET


class ForwardedMessage(Model, kw_only=True):
    """What a forward carried over from the original. Discord sends only these fields: there is
    no author and no id, since the original may be somewhere the reader cannot see."""

    content: str = ""
    timestamp: datetime | None = None
    edited_timestamp: datetime | None = None
    attachments: list[Attachment] = msgspec.field(default_factory=list[Attachment])
    embeds: list[msgspec.Raw] = msgspec.field(default_factory=list[msgspec.Raw])
    sticker_items: list[StickerItem] = msgspec.field(default_factory=list[StickerItem])
    flags: int = 0
    type: int = 0


class MessageSnapshot(Model, kw_only=True):
    message: ForwardedMessage


class Message(Model, kw_only=True):
    id: int
    channel_id: int
    guild_id: int | None = None
    author: User
    member: Member | None = None
    content: str = ""
    timestamp: datetime | None = None
    edited_timestamp: datetime | None = None
    tts: bool = False
    mention_everyone: bool = False
    mentions: list[User] = msgspec.field(default_factory=list[User])
    mention_roles: list[int] = msgspec.field(default_factory=list[int])
    attachments: list[Attachment] = msgspec.field(default_factory=list[Attachment])
    embeds: list[msgspec.Raw] = msgspec.field(default_factory=list[msgspec.Raw])
    #: Action rows, or layout components on a Components V2 message, as Discord sent them.
    components: list[msgspec.Raw] = msgspec.field(default_factory=list[msgspec.Raw])
    reactions: list[Reaction] = msgspec.field(default_factory=list[Reaction])
    pinned: bool = False
    webhook_id: int | None = None
    type: int = 0
    flags: int = 0
    application_id: int | None = None
    message_reference: MessageReference | None = None
    #: The forwarded message, when ``message_reference.type`` is 1; ``content`` is then empty.
    message_snapshots: list[MessageSnapshot] = msgspec.field(default_factory=list[MessageSnapshot])
    sticker_items: list[StickerItem] = msgspec.field(default_factory=list[StickerItem])
    poll: Poll | None = None
    thread: Channel | None = None
    position: int | None = None

    def __post_init__(self) -> None:
        # The member Discord attaches to a message carries neither the user nor the guild id.
        if self.member is not None:
            if self.member.user is None:
                self.member.user = self.author
            if self.member.guild_id is None:
                self.member.guild_id = self.guild_id

    @property
    def jump_url(self) -> str:
        return f"https://discord.com/channels/{self.guild_id or '@me'}/{self.channel_id}/{self.id}"

    @property
    def channel(self) -> PartialChannel:
        """The channel the message is in, for calling channel methods. Only ids are filled in."""
        return PartialChannel(id=self.channel_id, guild_id=self.guild_id)

    async def fetch(self) -> Message:
        return await client().get_message(self.channel_id, self.id)

    @overload
    async def reply(
        self,
        content: str | None = None,
        *,
        embed: Embed | None = None,
        embeds: Sequence[Embed] = (),
        components: Sequence[ActionRow] = (),
        files: Sequence[File] = (),
        allowed_mentions: AllowedMentions | None = None,
        mention_author: bool = False,
        tts: bool = False,
    ) -> Message: ...
    @overload
    async def reply(
        self,
        *,
        components: Sequence[LayoutComponent],
        files: Sequence[File] = (),
        allowed_mentions: AllowedMentions | None = None,
        mention_author: bool = False,
        tts: bool = False,
    ) -> Message: ...
    async def reply(
        self,
        content: str | None = None,
        *,
        embed: Embed | None = None,
        embeds: Sequence[Embed] = (),
        components: Sequence[Component] = (),
        files: Sequence[File] = (),
        allowed_mentions: AllowedMentions | None = None,
        mention_author: bool = False,
        tts: bool = False,
    ) -> Message:
        """Sends a message replying to this one. The author is not pinged unless ``mention_author``."""
        payload = compose(
            content,
            embed=embed,
            embeds=embeds,
            components=components,
            allowed_mentions=allowed_mentions,
            tts=tts,
            reference=MessageReference(message_id=self.id, channel_id=self.channel_id),
        )
        if mention_author and isinstance(payload.allowed_mentions, AllowedMentions):
            payload.allowed_mentions = msgspec.structs.replace(payload.allowed_mentions, replied_user=True)
        return await client().send_message(self.channel_id, payload, files)

    @overload
    async def edit(
        self,
        content: str | UnsetType | None = UNSET,
        *,
        embeds: Sequence[Embed] | UnsetType = UNSET,
        components: Sequence[ActionRow] | UnsetType = UNSET,
        files: Sequence[File] = (),
        allowed_mentions: AllowedMentions | UnsetType = UNSET,
        flags: int | UnsetType = UNSET,
    ) -> Message: ...
    @overload
    async def edit(
        self,
        *,
        components: Sequence[LayoutComponent],
        files: Sequence[File] = (),
        allowed_mentions: AllowedMentions | UnsetType = UNSET,
        flags: int | UnsetType = UNSET,
    ) -> Message: ...
    async def edit(
        self,
        content: str | UnsetType | None = UNSET,
        *,
        embeds: Sequence[Embed] | UnsetType = UNSET,
        components: Sequence[Component] | UnsetType = UNSET,
        files: Sequence[File] = (),
        allowed_mentions: AllowedMentions | UnsetType = UNSET,
        flags: int | UnsetType = UNSET,
    ) -> Message:
        """Edits the message; arguments left out are unchanged. ``content=None`` removes the text
        and ``embeds=[]`` the embeds. On other users' messages only ``flags`` can change."""
        payload = compose_edit(
            content, embeds=embeds, components=components, allowed_mentions=allowed_mentions, flags=flags
        )
        return await client().edit_message(self.channel_id, self.id, payload, files)

    async def delete(self, *, reason: str | None = None) -> None:
        await client().delete_message(self.channel_id, self.id, reason=reason)

    async def add_reaction(self, emoji: str | PartialEmoji) -> None:
        """``emoji`` is a unicode emoji, ``name:id`` for a custom one, or a :class:`PartialEmoji`."""
        await client().add_reaction(self.channel_id, self.id, emoji)

    async def remove_reaction(self, emoji: str | PartialEmoji, user: Snowflake | None = None) -> None:
        """Removes the bot's own reaction, or ``user``'s, which needs Manage Messages."""
        if user is None:
            await client().delete_own_reaction(self.channel_id, self.id, emoji)
        else:
            await client().delete_user_reaction(self.channel_id, self.id, emoji, snowflake_id(user))

    async def clear_reactions(self, emoji: str | PartialEmoji | None = None) -> None:
        """Removes every reaction, or only those for ``emoji``."""
        if emoji is None:
            await client().delete_all_reactions(self.channel_id, self.id)
        else:
            await client().delete_all_reactions_for_emoji(self.channel_id, self.id, emoji)

    async def fetch_reactions(
        self, emoji: str | PartialEmoji, *, burst: bool = False, after: int | None = None, limit: int | None = None
    ) -> list[User]:
        return await client().get_reactions(self.channel_id, self.id, emoji, burst=burst, after=after, limit=limit)

    async def pin(self, *, reason: str | None = None) -> None:
        await client().pin_message(self.channel_id, self.id, reason=reason)

    async def unpin(self, *, reason: str | None = None) -> None:
        await client().unpin_message(self.channel_id, self.id, reason=reason)

    async def crosspost(self) -> Message:
        """Publishes a message in an announcement channel to the channels following it."""
        return await client().crosspost_message(self.channel_id, self.id)

    async def create_thread(
        self,
        name: str,
        *,
        auto_archive_duration: int | UnsetType = UNSET,
        rate_limit_per_user: int | UnsetType | None = UNSET,
        reason: str | None = None,
    ) -> Channel:
        from luna.models.thread import ThreadFromMessagePayload  # noqa: PLC0415 - thread.py imports this module

        payload = ThreadFromMessagePayload(
            name=name, auto_archive_duration=auto_archive_duration, rate_limit_per_user=rate_limit_per_user
        )
        return await client().start_thread_from_message(self.channel_id, self.id, payload, reason=reason)

    async def end_poll(self) -> Message:
        return await client().end_poll(self.channel_id, self.id)

    async def fetch_answer_voters(
        self, answer_id: int, *, after: int | None = None, limit: int | None = None
    ) -> list[User]:
        return await client().get_answer_voters(self.channel_id, self.id, answer_id, after=after, limit=limit)


class AllowedMentions(Payload, kw_only=True):
    parse: list[Literal["roles", "users", "everyone"]] = msgspec.field(
        default_factory=list[Literal["roles", "users", "everyone"]]
    )
    roles: list[int] | UnsetType = UNSET
    users: list[int] | UnsetType = UNSET
    replied_user: bool = False

    @classmethod
    def none(cls) -> AllowedMentions:
        return cls()

    @classmethod
    def users_only(cls) -> AllowedMentions:
        return cls(parse=["users"])


class AttachmentPayload(Payload, kw_only=True):
    id: int
    filename: str
    description: str | UnsetType = UNSET


class MessagePayload(Payload, kw_only=True):
    content: str | UnsetType = UNSET
    tts: bool = False
    embeds: list[Embed] | UnsetType = UNSET
    allowed_mentions: AllowedMentions | UnsetType = UNSET
    message_reference: MessageReference | UnsetType = UNSET
    components: list[Component] | UnsetType = UNSET
    attachments: list[AttachmentPayload] | UnsetType = UNSET
    flags: int | UnsetType = UNSET
    sticker_ids: list[int] | UnsetType = UNSET
    poll: PollCreatePayload | UnsetType = UNSET
    nonce: int | str | UnsetType = UNSET
    enforce_nonce: bool | UnsetType = UNSET


def compose(
    content: str | None = None,
    *,
    embed: Embed | None = None,
    embeds: Sequence[Embed] = (),
    components: Sequence[Component] = (),
    allowed_mentions: AllowedMentions | None = None,
    tts: bool = False,
    flags: int | UnsetType = UNSET,
    reference: MessageReference | UnsetType = UNSET,
) -> MessagePayload:
    """Builds the payload behind every model method that sends a message.

    Mentions default to the bound client's ``allowed_mentions``, users only unless the bot
    configured otherwise, so echoing user input cannot ping ``@everyone`` or roles. Layout
    components set :data:`~luna.models.IS_COMPONENTS_V2`, which Discord rejects alongside
    ``content`` or embeds.
    """
    all_embeds = [embed, *embeds] if embed is not None else list(embeds)
    if allowed_mentions is None:
        allowed_mentions = binding().allowed_mentions or AllowedMentions.users_only()
    if needs_components_v2(components):
        if content is not None or all_embeds:
            raise ValueError("layout components (Components v2) cannot be sent with content or embeds")
        flags = (0 if isinstance(flags, UnsetType) else flags) | IS_COMPONENTS_V2
    return MessagePayload(
        content=content if content is not None else UNSET,
        embeds=all_embeds or UNSET,
        components=list(components) or UNSET,
        allowed_mentions=allowed_mentions,
        message_reference=reference,
        flags=flags,
        tts=tts,
    )


def compose_edit(
    content: str | UnsetType | None = UNSET,
    *,
    embeds: Sequence[Embed] | UnsetType = UNSET,
    components: Sequence[Component] | UnsetType = UNSET,
    allowed_mentions: AllowedMentions | UnsetType = UNSET,
    flags: int | UnsetType = UNSET,
) -> MessagePayload:
    """Builds the payload of a message edit. Arguments left out are unchanged and ``content=None``
    removes the text. Layout components set :data:`~luna.models.IS_COMPONENTS_V2`, as in
    :func:`compose`; Discord does not let an edit take the flag off again."""
    if not isinstance(components, UnsetType) and needs_components_v2(components):
        if isinstance(content, str) or (not isinstance(embeds, UnsetType) and embeds):
            raise ValueError("layout components (Components v2) cannot be sent with content or embeds")
        flags = (0 if isinstance(flags, UnsetType) else flags) | IS_COMPONENTS_V2
    return MessagePayload(
        content="" if content is None else content,
        embeds=UNSET if isinstance(embeds, UnsetType) else list(embeds),
        components=UNSET if isinstance(components, UnsetType) else list(components),
        allowed_mentions=allowed_mentions,
        flags=flags,
    )


class MessagePin(Model, kw_only=True):
    pinned_at: datetime
    message: Message


class PinList(Model, kw_only=True):
    items: list[MessagePin] = msgspec.field(default_factory=list[MessagePin])
    has_more: bool = False


class MessageSearch(Model, kw_only=True):
    """Result of Search Guild Messages. Use :attr:`found` for the matching messages."""

    total_results: int = 0
    messages: list[list[Message]] = msgspec.field(default_factory=list[list[Message]])
    threads: list[Channel] = msgspec.field(default_factory=list[Channel])
    members: list[ThreadMember] = msgspec.field(default_factory=list[ThreadMember])
    doing_deep_historical_index: bool = False
    documents_indexed: int | None = None

    @property
    def found(self) -> list[Message]:
        # Each hit used to come with surrounding context; Discord now sends the hit alone.
        return [group[0] for group in self.messages if group]
