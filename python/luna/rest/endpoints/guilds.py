"""Guild settings, channel layout, integrations, the widget, welcome screen and onboarding."""

from __future__ import annotations

from collections.abc import Sequence
from typing import Literal

from luna.models import (
    Channel,
    ChannelCreatePayload,
    ChannelPositionPayload,
    Guild,
    GuildEditPayload,
    GuildPreview,
    GuildWidget,
    GuildWidgetSettings,
    GuildWidgetSettingsPayload,
    Integration,
    Onboarding,
    OnboardingEditPayload,
    WelcomeScreen,
    WelcomeScreenEditPayload,
)
from luna.rest.route import Route
from luna.rest.transport import Transport, decoder, query

__all__ = ("GuildEndpoints",)

type WidgetStyle = Literal["shield", "banner1", "banner2", "banner3", "banner4"]

_guild = decoder(Guild)
_preview = decoder(GuildPreview)
_channel = decoder(Channel)
_channels = decoder(list[Channel])
_integrations = decoder(list[Integration])
_widget_settings = decoder(GuildWidgetSettings)
_widget = decoder(GuildWidget)
_welcome_screen = decoder(WelcomeScreen)
_onboarding = decoder(Onboarding)


class GuildEndpoints(Transport):
    __slots__: tuple[str, ...] = ()

    async def get_guild(self, guild_id: int, *, with_counts: bool | None = None) -> Guild:
        route = Route.of("GET", "/guilds/{guild_id}", guild_id=guild_id)
        return _guild.decode(await self.raw(route, query=query(with_counts=with_counts)))

    async def get_guild_preview(self, guild_id: int) -> GuildPreview:
        return _preview.decode(await self.raw(Route.of("GET", "/guilds/{guild_id}/preview", guild_id=guild_id)))

    async def edit_guild(self, guild_id: int, payload: GuildEditPayload, *, reason: str | None = None) -> Guild:
        route = Route.of("PATCH", "/guilds/{guild_id}", guild_id=guild_id)
        return _guild.decode(await self.raw(route, json=payload, reason=reason))

    async def get_guild_channels(self, guild_id: int) -> list[Channel]:
        """Every channel except threads."""
        return _channels.decode(await self.raw(Route.of("GET", "/guilds/{guild_id}/channels", guild_id=guild_id)))

    async def create_guild_channel(
        self, guild_id: int, payload: ChannelCreatePayload, *, reason: str | None = None
    ) -> Channel:
        route = Route.of("POST", "/guilds/{guild_id}/channels", guild_id=guild_id)
        return _channel.decode(await self.raw(route, json=payload, reason=reason))

    async def edit_channel_positions(
        self, guild_id: int, positions: Sequence[ChannelPositionPayload], *, reason: str | None = None
    ) -> None:
        route = Route.of("PATCH", "/guilds/{guild_id}/channels", guild_id=guild_id)
        _ = await self.raw(route, json=list(positions), reason=reason)

    async def get_integrations(self, guild_id: int) -> list[Integration]:
        """At most 50: Discord does not return a guild's other integrations."""
        route = Route.of("GET", "/guilds/{guild_id}/integrations", guild_id=guild_id)
        return _integrations.decode(await self.raw(route))

    async def delete_integration(self, guild_id: int, integration_id: int, *, reason: str | None = None) -> None:
        """Also deletes the integration's webhooks and kicks its bot."""
        route = Route.of(
            "DELETE",
            "/guilds/{guild_id}/integrations/{integration_id}",
            guild_id=guild_id,
            integration_id=integration_id,
        )
        _ = await self.raw(route, reason=reason)

    async def get_widget_settings(self, guild_id: int) -> GuildWidgetSettings:
        route = Route.of("GET", "/guilds/{guild_id}/widget", guild_id=guild_id)
        return _widget_settings.decode(await self.raw(route))

    async def edit_widget(
        self, guild_id: int, payload: GuildWidgetSettingsPayload, *, reason: str | None = None
    ) -> GuildWidgetSettings:
        route = Route.of("PATCH", "/guilds/{guild_id}/widget", guild_id=guild_id)
        return _widget_settings.decode(await self.raw(route, json=payload, reason=reason))

    async def get_widget(self, guild_id: int) -> GuildWidget:
        """The public widget data. Sent without the bot token: anyone may read it."""
        route = Route.of("GET", "/guilds/{guild_id}/widget.json", guild_id=guild_id)
        return _widget.decode(await self.raw(route, authenticated=False))

    async def get_widget_image(self, guild_id: int, *, style: WidgetStyle | None = None) -> bytes:
        """The widget as a PNG."""
        route = Route.of("GET", "/guilds/{guild_id}/widget.png", guild_id=guild_id)
        return await self.raw(route, query=query(style=style), authenticated=False)

    async def get_welcome_screen(self, guild_id: int) -> WelcomeScreen:
        route = Route.of("GET", "/guilds/{guild_id}/welcome-screen", guild_id=guild_id)
        return _welcome_screen.decode(await self.raw(route))

    async def edit_welcome_screen(
        self, guild_id: int, payload: WelcomeScreenEditPayload, *, reason: str | None = None
    ) -> WelcomeScreen:
        route = Route.of("PATCH", "/guilds/{guild_id}/welcome-screen", guild_id=guild_id)
        return _welcome_screen.decode(await self.raw(route, json=payload, reason=reason))

    async def get_onboarding(self, guild_id: int) -> Onboarding:
        route = Route.of("GET", "/guilds/{guild_id}/onboarding", guild_id=guild_id)
        return _onboarding.decode(await self.raw(route))

    async def edit_onboarding(
        self, guild_id: int, payload: OnboardingEditPayload, *, reason: str | None = None
    ) -> Onboarding:
        route = Route.of("PUT", "/guilds/{guild_id}/onboarding", guild_id=guild_id)
        return _onboarding.decode(await self.raw(route, json=payload, reason=reason))
