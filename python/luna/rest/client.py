"""Typed REST calls. Rate limiting, retries and the invalid request guard run in Rust."""

from __future__ import annotations

from luna._native import RestClient
from luna.rest.endpoints.applications import ApplicationEndpoints
from luna.rest.endpoints.channels import ChannelEndpoints
from luna.rest.endpoints.commands import CommandEndpoints
from luna.rest.endpoints.expressions import ExpressionEndpoints
from luna.rest.endpoints.gateway import GatewayEndpoints
from luna.rest.endpoints.guilds import GuildEndpoints
from luna.rest.endpoints.identities import IdentityEndpoints
from luna.rest.endpoints.interactions import InteractionEndpoints
from luna.rest.endpoints.invites import InviteEndpoints
from luna.rest.endpoints.lobbies import LobbyEndpoints
from luna.rest.endpoints.members import MemberEndpoints
from luna.rest.endpoints.messages import MessageEndpoints
from luna.rest.endpoints.moderation import ModerationEndpoints
from luna.rest.endpoints.monetization import MonetizationEndpoints
from luna.rest.endpoints.roles import RoleEndpoints
from luna.rest.endpoints.scheduled_events import ScheduledEventEndpoints
from luna.rest.endpoints.templates import TemplateEndpoints
from luna.rest.endpoints.threads import ThreadEndpoints
from luna.rest.endpoints.users import CurrentUserEndpoints, UserEndpoints
from luna.rest.endpoints.voice import VoiceEndpoints
from luna.rest.endpoints.webhooks import WebhookEndpoints
from luna.rest.oauth2 import OAuth2Client

__all__ = ("HTTPClient",)


class HTTPClient(
    GatewayEndpoints,
    ApplicationEndpoints,
    CommandEndpoints,
    InteractionEndpoints,
    IdentityEndpoints,
    CurrentUserEndpoints,
    UserEndpoints,
    ChannelEndpoints,
    ThreadEndpoints,
    MessageEndpoints,
    GuildEndpoints,
    MemberEndpoints,
    RoleEndpoints,
    ModerationEndpoints,
    ExpressionEndpoints,
    InviteEndpoints,
    WebhookEndpoints,
    VoiceEndpoints,
    ScheduledEventEndpoints,
    TemplateEndpoints,
    MonetizationEndpoints,
    LobbyEndpoints,
):
    """Every route Discord accepts a bot token for. Use :meth:`raw` for anything else."""

    __slots__: tuple[str, ...] = ()

    def __init__(self, native: RestClient) -> None:
        super().__init__(native)

    def oauth2(self, access_token: str) -> OAuth2Client:
        """A client acting as the user who granted ``access_token``.

        It shares this client's connection pool, global limit and invalid request budget (that
        budget is per IP), but gets its own rate limit buckets, and a rejected user token never
        disables the bot token.
        """
        return OAuth2Client(self._native, access_token)
