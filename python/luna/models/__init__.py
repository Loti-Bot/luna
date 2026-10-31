"""Typed Discord payloads, decoded with msgspec.

Incoming payloads are decoded in lax mode so snowflakes, which Discord sends as strings,
arrive as ``int``. Structs are created with ``gc=False``: they hold no reference cycles,
and skipping GC tracking makes millions of short-lived event objects cheaper.
"""

from __future__ import annotations

from datetime import UTC, datetime
from typing import ClassVar, Literal, override

import msgspec
from msgspec import UNSET, UnsetType

__all__ = (
    "UNSET",
    "ActionRow",
    "AllowedMentions",
    "Application",
    "ApplicationCommand",
    "Attachment",
    "AttachmentPayload",
    "Button",
    "Component",
    "Embed",
    "EmbedAuthor",
    "EmbedField",
    "EmbedFooter",
    "EmbedImage",
    "Emoji",
    "GatewayBot",
    "Guild",
    "Interaction",
    "InteractionData",
    "InteractionOption",
    "InteractionResponse",
    "Member",
    "Message",
    "MessagePayload",
    "MessageReference",
    "PartialChannel",
    "PartialEmoji",
    "Resolved",
    "Role",
    "SelectOption",
    "SessionStartLimit",
    "StringSelect",
    "TextInput",
    "UnavailableGuild",
    "UnsetType",
    "User",
)

CDN = "https://cdn.discordapp.com"
DISCORD_EPOCH_MS = 1_420_070_400_000


def snowflake_time(snowflake: int) -> datetime:
    return datetime.fromtimestamp(((snowflake >> 22) + DISCORD_EPOCH_MS) / 1000, tz=UTC)


class Model(msgspec.Struct, kw_only=True, omit_defaults=True, gc=False):
    """Base for payloads received from Discord."""


class Payload(msgspec.Struct, kw_only=True, omit_defaults=True, gc=False):
    """Base for payloads sent to Discord. Unset fields are left out of the JSON entirely."""


class User(Model, kw_only=True):
    id: int
    username: str = ""
    global_name: str | None = None
    discriminator: str = "0"
    avatar: str | None = None
    bot: bool = False
    system: bool = False
    public_flags: int = 0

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


class Member(Model, kw_only=True):
    user: User | None = None
    nick: str | None = None
    avatar: str | None = None
    roles: list[int] = msgspec.field(default_factory=list[int])
    joined_at: datetime | None = None
    premium_since: datetime | None = None
    deaf: bool = False
    mute: bool = False
    pending: bool = False
    flags: int = 0
    communication_disabled_until: datetime | None = None
    permissions: int | None = None
    """Only present on interactions: the member's permissions in the interaction channel."""

    @property
    def display_name(self) -> str:
        if self.nick:
            return self.nick
        return self.user.display_name if self.user else ""


class Role(Model, kw_only=True):
    id: int
    name: str = ""
    color: int = 0
    position: int = 0
    permissions: int = 0
    hoist: bool = False
    managed: bool = False
    mentionable: bool = False

    @property
    def mention(self) -> str:
        return f"<@&{self.id}>"


class PartialChannel(Model, kw_only=True):
    id: int
    type: int = 0
    name: str | None = None
    guild_id: int | None = None
    parent_id: int | None = None
    permissions: int | None = None

    @property
    def mention(self) -> str:
        return f"<#{self.id}>"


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
    managed: bool = False
    available: bool = True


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
    message_id: int
    channel_id: int | UnsetType = UNSET
    guild_id: int | UnsetType = UNSET
    fail_if_not_exists: bool = False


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
    pinned: bool = False
    webhook_id: int | None = None
    type: int = 0
    flags: int = 0
    application_id: int | None = None
    message_reference: msgspec.Raw | None = None

    @property
    def jump_url(self) -> str:
        return f"https://discord.com/channels/{self.guild_id or '@me'}/{self.channel_id}/{self.id}"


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


class Button(Payload, tag_field="type", tag=2, kw_only=True):
    style: int
    label: str | UnsetType = UNSET
    emoji: PartialEmoji | UnsetType = UNSET
    custom_id: str | UnsetType = UNSET
    url: str | UnsetType = UNSET
    disabled: bool = False


class SelectOption(Payload, kw_only=True):
    label: str
    value: str
    description: str | UnsetType = UNSET
    default: bool = False


class StringSelect(Payload, tag_field="type", tag=3, kw_only=True):
    custom_id: str
    options: list[SelectOption]
    placeholder: str | UnsetType = UNSET
    min_values: int = 1
    max_values: int = 1
    disabled: bool = False


class TextInput(Payload, tag_field="type", tag=4, kw_only=True):
    custom_id: str
    style: int
    label: str
    min_length: int | UnsetType = UNSET
    max_length: int | UnsetType = UNSET
    required: bool = True
    value: str | UnsetType = UNSET
    placeholder: str | UnsetType = UNSET


class ActionRow(Payload, tag_field="type", tag=1, kw_only=True):
    components: list[Button | StringSelect | TextInput]


type Component = ActionRow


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


class InteractionResponse(Payload, kw_only=True):
    type: int
    data: MessagePayload | UnsetType = UNSET


class Resolved(Model, kw_only=True):
    users: dict[int, User] = msgspec.field(default_factory=dict[int, User])
    members: dict[int, Member] = msgspec.field(default_factory=dict[int, Member])
    roles: dict[int, Role] = msgspec.field(default_factory=dict[int, Role])
    channels: dict[int, PartialChannel] = msgspec.field(default_factory=dict[int, PartialChannel])
    attachments: dict[int, Attachment] = msgspec.field(default_factory=dict[int, Attachment])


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

    @property
    def author(self) -> User | None:
        if self.member is not None and self.member.user is not None:
            return self.member.user
        return self.user


class Guild(Model, kw_only=True):
    id: int
    name: str = ""
    icon: str | None = None
    owner_id: int = 0
    member_count: int = 0
    unavailable: bool = False
    preferred_locale: str = "en-US"
    features: list[str] = msgspec.field(default_factory=list[str])


class UnavailableGuild(Model, kw_only=True):
    id: int
    unavailable: bool = True


class SessionStartLimit(Model, kw_only=True):
    total: int
    remaining: int
    reset_after: int
    max_concurrency: int


class GatewayBot(Model, kw_only=True):
    url: str
    shards: int
    session_start_limit: SessionStartLimit


class Application(Model, kw_only=True):
    id: int
    name: str = ""
    flags: int = 0
    bot_public: bool = True


class ApplicationCommand(Model, kw_only=True):
    id: int
    application_id: int
    name: str
    description: str = ""
    type: int = 1
    guild_id: int | None = None
    version: int = 0
