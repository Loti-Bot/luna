# pyright: reportImportCycles=false
# Model methods return and build higher-level resources (User.send returns a Message);
# those imports are type-only or deferred into the method, so nothing cycles at runtime.
from __future__ import annotations

from datetime import datetime
from typing import TYPE_CHECKING

import msgspec
from msgspec import UNSET, UnsetType

from luna.models._state import client
from luna.models.base import Model, Payload, Snowflake, snowflake_id
from luna.models.expressions import Emoji, Sticker
from luna.models.moderation import Ban, BanPayload
from luna.models.role import Role
from luna.models.user import User

if TYPE_CHECKING:
    from luna.models.channel import Channel, ChannelCreatePayload
    from luna.models.invite import Invite
    from luna.models.member import Member
    from luna.models.role import RolePayload
    from luna.models.scheduled_event import ScheduledEvent
    from luna.models.thread import ThreadList
    from luna.models.webhook import Webhook

__all__ = (
    "Guild",
    "GuildEditPayload",
    "GuildPreview",
    "GuildWidget",
    "GuildWidgetSettings",
    "GuildWidgetSettingsPayload",
    "IncidentsData",
    "Integration",
    "IntegrationAccount",
    "Onboarding",
    "OnboardingEditPayload",
    "OnboardingPrompt",
    "OnboardingPromptOption",
    "PartialGuild",
    "UnavailableGuild",
    "WelcomeScreen",
    "WelcomeScreenChannel",
    "WelcomeScreenEditPayload",
)


class IncidentsData(Model, kw_only=True):
    invites_disabled_until: datetime | None = None
    dms_disabled_until: datetime | None = None
    dm_spam_detected_at: datetime | None = None
    raid_detected_at: datetime | None = None


class WelcomeScreenChannel(Model, kw_only=True):
    channel_id: int
    description: str
    emoji_id: int | None = None
    emoji_name: str | None = None


class WelcomeScreen(Model, kw_only=True):
    description: str | None = None
    welcome_channels: list[WelcomeScreenChannel] = msgspec.field(default_factory=list[WelcomeScreenChannel])


class WelcomeScreenEditPayload(Payload, kw_only=True):
    enabled: bool | UnsetType | None = UNSET
    welcome_channels: list[WelcomeScreenChannel] | UnsetType | None = UNSET
    description: str | UnsetType | None = UNSET


class Guild(Model, kw_only=True):
    id: int
    name: str = ""
    icon: str | None = None
    splash: str | None = None
    discovery_splash: str | None = None
    banner: str | None = None
    description: str | None = None
    owner_id: int = 0
    member_count: int = 0
    """Only sent in Guild Create; REST responses carry ``approximate_member_count`` instead."""
    unavailable: bool = False
    preferred_locale: str = "en-US"
    features: list[str] = msgspec.field(default_factory=list[str])
    roles: list[Role] = msgspec.field(default_factory=list[Role])
    emojis: list[Emoji] = msgspec.field(default_factory=list[Emoji])
    stickers: list[Sticker] = msgspec.field(default_factory=list[Sticker])
    afk_channel_id: int | None = None
    afk_timeout: int = 0
    widget_enabled: bool = False
    widget_channel_id: int | None = None
    verification_level: int = 0
    default_message_notifications: int = 0
    explicit_content_filter: int = 0
    mfa_level: int = 0
    nsfw_level: int = 0
    application_id: int | None = None
    system_channel_id: int | None = None
    system_channel_flags: int = 0
    rules_channel_id: int | None = None
    public_updates_channel_id: int | None = None
    safety_alerts_channel_id: int | None = None
    max_presences: int | None = None
    max_members: int | None = None
    max_video_channel_users: int | None = None
    max_stage_video_channel_users: int | None = None
    vanity_url_code: str | None = None
    premium_tier: int = 0
    premium_subscription_count: int = 0
    premium_progress_bar_enabled: bool = False
    approximate_member_count: int | None = None
    approximate_presence_count: int | None = None
    welcome_screen: WelcomeScreen | None = None
    incidents_data: IncidentsData | None = None

    def __post_init__(self) -> None:
        for role in self.roles:
            role.guild_id = self.id

    async def fetch(self, *, with_counts: bool | None = None) -> Guild:
        return await client().get_guild(self.id, with_counts=with_counts)

    async def edit(self, payload: GuildEditPayload, *, reason: str | None = None) -> Guild:
        return await client().edit_guild(self.id, payload, reason=reason)

    async def leave(self) -> None:
        await client().leave_guild(self.id)

    async def fetch_member(self, user: Snowflake) -> Member:
        return await client().get_member(self.id, snowflake_id(user))

    async def fetch_members(self, *, limit: int | None = None, after: int | None = None) -> list[Member]:
        """Needs the ``GUILD_MEMBERS`` intent. Page by passing the highest user id seen as ``after``."""
        return await client().list_members(self.id, limit=limit, after=after)

    async def search_members(self, query: str, *, limit: int | None = None) -> list[Member]:
        """Members whose username or nickname starts with ``query``."""
        return await client().search_members(self.id, query, limit=limit)

    async def kick(self, user: Snowflake, *, reason: str | None = None) -> None:
        await client().kick_member(self.id, snowflake_id(user), reason=reason)

    async def ban(
        self, user: Snowflake, *, delete_message_seconds: int | UnsetType = UNSET, reason: str | None = None
    ) -> None:
        """``delete_message_seconds`` removes the user's messages from that window, up to 7 days."""
        payload = BanPayload(delete_message_seconds=delete_message_seconds)
        await client().ban(self.id, snowflake_id(user), payload, reason=reason)

    async def unban(self, user: Snowflake, *, reason: str | None = None) -> None:
        await client().unban(self.id, snowflake_id(user), reason=reason)

    async def fetch_ban(self, user: Snowflake) -> Ban:
        return await client().get_ban(self.id, snowflake_id(user))

    async def fetch_bans(
        self, *, limit: int | None = None, before: int | None = None, after: int | None = None
    ) -> list[Ban]:
        return await client().get_bans(self.id, limit=limit, before=before, after=after)

    async def fetch_channels(self) -> list[Channel]:
        return await client().get_guild_channels(self.id)

    async def create_channel(self, payload: ChannelCreatePayload, *, reason: str | None = None) -> Channel:
        return await client().create_guild_channel(self.id, payload, reason=reason)

    async def fetch_active_threads(self) -> ThreadList:
        return await client().list_active_guild_threads(self.id)

    async def fetch_roles(self) -> list[Role]:
        return await client().get_roles(self.id)

    async def create_role(self, payload: RolePayload, *, reason: str | None = None) -> Role:
        return await client().create_role(self.id, payload, reason=reason)

    async def fetch_emojis(self) -> list[Emoji]:
        return await client().get_guild_emojis(self.id)

    async def fetch_invites(self) -> list[Invite]:
        return await client().get_guild_invites(self.id)

    async def fetch_webhooks(self) -> list[Webhook]:
        return await client().get_guild_webhooks(self.id)

    async def fetch_scheduled_events(self, *, with_user_count: bool | None = None) -> list[ScheduledEvent]:
        return await client().get_scheduled_events(self.id, with_user_count=with_user_count)


class UnavailableGuild(Model, kw_only=True):
    id: int
    unavailable: bool = True


class PartialGuild(Model, kw_only=True):
    """An entry of Get Current User Guilds."""

    id: int
    name: str = ""
    icon: str | None = None
    banner: str | None = None
    owner: bool = False
    permissions: int = 0
    features: list[str] = msgspec.field(default_factory=list[str])
    approximate_member_count: int | None = None
    approximate_presence_count: int | None = None


class GuildPreview(Model, kw_only=True):
    id: int
    name: str
    icon: str | None = None
    splash: str | None = None
    discovery_splash: str | None = None
    emojis: list[Emoji] = msgspec.field(default_factory=list[Emoji])
    features: list[str] = msgspec.field(default_factory=list[str])
    approximate_member_count: int = 0
    approximate_presence_count: int = 0
    description: str | None = None
    stickers: list[Sticker] = msgspec.field(default_factory=list[Sticker])


class GuildEditPayload(Payload, kw_only=True):
    """Body of Modify Guild. Images are data URIs; ``None`` removes one."""

    name: str | UnsetType = UNSET
    verification_level: int | UnsetType | None = UNSET
    default_message_notifications: int | UnsetType | None = UNSET
    explicit_content_filter: int | UnsetType | None = UNSET
    afk_channel_id: int | UnsetType | None = UNSET
    afk_timeout: int | UnsetType = UNSET
    icon: str | UnsetType | None = UNSET
    splash: str | UnsetType | None = UNSET
    discovery_splash: str | UnsetType | None = UNSET
    banner: str | UnsetType | None = UNSET
    system_channel_id: int | UnsetType | None = UNSET
    system_channel_flags: int | UnsetType = UNSET
    rules_channel_id: int | UnsetType | None = UNSET
    public_updates_channel_id: int | UnsetType | None = UNSET
    preferred_locale: str | UnsetType | None = UNSET
    features: list[str] | UnsetType = UNSET
    description: str | UnsetType | None = UNSET
    premium_progress_bar_enabled: bool | UnsetType = UNSET
    safety_alerts_channel_id: int | UnsetType | None = UNSET


class IntegrationAccount(Model, kw_only=True):
    id: str
    name: str


class Integration(Model, kw_only=True):
    id: int
    name: str
    type: str
    enabled: bool = False
    syncing: bool = False
    role_id: int | None = None
    enable_emoticons: bool = False
    expire_behavior: int | None = None
    expire_grace_period: int | None = None
    user: User | None = None
    account: IntegrationAccount | None = None
    synced_at: datetime | None = None
    subscriber_count: int | None = None
    revoked: bool = False
    application: msgspec.Raw | None = None
    scopes: list[str] = msgspec.field(default_factory=list[str])


class GuildWidgetSettings(Model, kw_only=True):
    enabled: bool = False
    channel_id: int | None = None


class GuildWidgetSettingsPayload(Payload, kw_only=True):
    enabled: bool | UnsetType = UNSET
    channel_id: int | UnsetType | None = UNSET


class GuildWidget(Model, kw_only=True):
    """The public widget. Member entries are anonymised and only cover online users."""

    id: int
    name: str
    instant_invite: str | None = None
    channels: list[msgspec.Raw] = msgspec.field(default_factory=list[msgspec.Raw])
    members: list[msgspec.Raw] = msgspec.field(default_factory=list[msgspec.Raw])
    presence_count: int = 0


class OnboardingPromptOption(Model, kw_only=True):
    """Leave ``id`` unset for a new option. Set either ``emoji_id`` or ``emoji_name``."""

    id: int | UnsetType = UNSET
    title: str
    description: str | None = None
    channel_ids: list[int] = msgspec.field(default_factory=list[int])
    role_ids: list[int] = msgspec.field(default_factory=list[int])
    emoji_id: int | None = None
    emoji_name: str | None = None
    emoji_animated: bool | None = None


class OnboardingPrompt(Model, kw_only=True):
    id: int | UnsetType = UNSET
    type: int = 0
    title: str
    options: list[OnboardingPromptOption] = msgspec.field(default_factory=list[OnboardingPromptOption])
    single_select: bool = False
    required: bool = False
    in_onboarding: bool = False


class Onboarding(Model, kw_only=True):
    guild_id: int
    prompts: list[OnboardingPrompt] = msgspec.field(default_factory=list[OnboardingPrompt])
    default_channel_ids: list[int] = msgspec.field(default_factory=list[int])
    enabled: bool = False
    mode: int = 0


class OnboardingEditPayload(Payload, kw_only=True):
    prompts: list[OnboardingPrompt] | UnsetType = UNSET
    default_channel_ids: list[int] | UnsetType = UNSET
    enabled: bool | UnsetType = UNSET
    mode: int | UnsetType = UNSET
