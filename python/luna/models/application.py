from __future__ import annotations

from datetime import datetime

import msgspec
from msgspec import UNSET, UnsetType

from luna.models.base import Model, Payload
from luna.models.user import User

# Team member who accepted the invite; invited members are listed but hold no access yet.
_ACCEPTED = 2

__all__ = (
    "ActivityInstance",
    "ActivityLocation",
    "Application",
    "ApplicationEditPayload",
    "AuthorizationInfo",
    "InstallParams",
    "IntegrationTypeConfig",
    "RoleConnection",
    "RoleConnectionMetadata",
    "RoleConnectionPayload",
    "Team",
    "TeamMember",
)


class InstallParams(Model, kw_only=True):
    scopes: list[str] = msgspec.field(default_factory=list[str])
    permissions: str = "0"


class IntegrationTypeConfig(Model, kw_only=True):
    oauth2_install_params: InstallParams | UnsetType = UNSET


class TeamMember(Model, kw_only=True):
    user: User
    membership_state: int = _ACCEPTED
    """1 invited, 2 accepted."""
    team_id: int | None = None
    role: str = ""


class Team(Model, kw_only=True):
    id: int
    name: str = ""
    icon: str | None = None
    owner_user_id: int | None = None
    members: list[TeamMember] = msgspec.field(default_factory=list[TeamMember])


class Application(Model, kw_only=True):
    id: int
    name: str = ""
    icon: str | None = None
    description: str = ""
    flags: int = 0
    bot_public: bool = True
    bot_require_code_grant: bool = False
    bot: User | None = None
    owner: User | None = None
    team: Team | None = None
    verify_key: str = ""
    guild_id: int | None = None
    primary_sku_id: int | None = None
    slug: str | None = None
    cover_image: str | None = None
    terms_of_service_url: str | None = None
    privacy_policy_url: str | None = None
    rpc_origins: list[str] = msgspec.field(default_factory=list[str])
    redirect_uris: list[str] = msgspec.field(default_factory=list[str])
    tags: list[str] = msgspec.field(default_factory=list[str])
    approximate_guild_count: int | None = None
    approximate_user_install_count: int | None = None
    interactions_endpoint_url: str | None = None
    role_connections_verification_url: str | None = None
    event_webhooks_url: str | None = None
    event_webhooks_status: int | None = None
    event_webhooks_types: list[str] = msgspec.field(default_factory=list[str])
    install_params: InstallParams | None = None
    integration_types_config: dict[int, IntegrationTypeConfig] = msgspec.field(
        default_factory=dict[int, IntegrationTypeConfig]
    )
    custom_install_url: str | None = None

    @property
    def owner_ids(self) -> frozenset[int]:
        """The app's owner, or the accepted members of the team that owns it who can act on the app.

        Read-only team members are left out: Discord lets them look at the app, not run it.
        """
        if self.team is None:
            return frozenset({self.owner.id}) if self.owner is not None else frozenset()
        ids = {
            member.user.id
            for member in self.team.members
            if member.membership_state == _ACCEPTED and member.role != "read_only"
        }
        if self.team.owner_user_id is not None:
            ids.add(self.team.owner_user_id)
        return frozenset(ids)


class ApplicationEditPayload(Payload, kw_only=True):
    """Body of Edit Current Application. Only the ``*_LIMITED`` intent flags can change."""

    custom_install_url: str | UnsetType = UNSET
    description: str | UnsetType = UNSET
    role_connections_verification_url: str | UnsetType = UNSET
    install_params: InstallParams | UnsetType = UNSET
    integration_types_config: dict[int, IntegrationTypeConfig] | UnsetType = UNSET
    flags: int | UnsetType = UNSET
    icon: str | UnsetType | None = UNSET
    cover_image: str | UnsetType | None = UNSET
    interactions_endpoint_url: str | UnsetType = UNSET
    tags: list[str] | UnsetType = UNSET
    event_webhooks_url: str | UnsetType = UNSET
    event_webhooks_status: int | UnsetType = UNSET
    event_webhooks_types: list[str] | UnsetType = UNSET


class ActivityLocation(Model, kw_only=True):
    id: str
    kind: str
    """``"gc"`` for a guild channel, ``"pc"`` for a DM or group DM."""
    channel_id: int
    guild_id: int | None = None


class ActivityInstance(Model, kw_only=True):
    application_id: int
    instance_id: str
    launch_id: int
    location: ActivityLocation
    users: list[int] = msgspec.field(default_factory=list[int])


class RoleConnectionMetadata(Model, kw_only=True):
    type: int
    key: str
    name: str
    description: str
    name_localizations: dict[str, str] | UnsetType = UNSET
    description_localizations: dict[str, str] | UnsetType = UNSET


class RoleConnection(Model, kw_only=True):
    platform_name: str | None = None
    platform_username: str | None = None
    metadata: dict[str, str] = msgspec.field(default_factory=dict[str, str])


class RoleConnectionPayload(Payload, kw_only=True):
    """``metadata`` values are stringified: integers, ISO8601 dates, or ``"1"``/``"0"`` for booleans."""

    platform_name: str | UnsetType = UNSET
    platform_username: str | UnsetType = UNSET
    metadata: dict[str, str] | UnsetType = UNSET


class AuthorizationInfo(Model, kw_only=True):
    """What an OAuth2 access token grants."""

    application: Application
    scopes: list[str] = msgspec.field(default_factory=list[str])
    expires: datetime | None = None
    user: User | None = None
