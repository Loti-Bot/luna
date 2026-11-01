from __future__ import annotations

from luna.models import GuildTemplate, GuildTemplateCreatePayload, GuildTemplateEditPayload
from luna.rest.route import Route
from luna.rest.transport import Transport, decoder

__all__ = ("TemplateEndpoints",)

_template = decoder(GuildTemplate)
_templates = decoder(list[GuildTemplate])


class TemplateEndpoints(Transport):
    __slots__: tuple[str, ...] = ()

    async def get_template(self, code: str) -> GuildTemplate:
        route = Route.of("GET", "/guilds/templates/{template_code}", template_code=code)
        return _template.decode(await self.raw(route))

    async def get_guild_templates(self, guild_id: int) -> list[GuildTemplate]:
        route = Route.of("GET", "/guilds/{guild_id}/templates", guild_id=guild_id)
        return _templates.decode(await self.raw(route))

    async def create_guild_template(self, guild_id: int, payload: GuildTemplateCreatePayload) -> GuildTemplate:
        route = Route.of("POST", "/guilds/{guild_id}/templates", guild_id=guild_id)
        return _template.decode(await self.raw(route, json=payload))

    async def sync_guild_template(self, guild_id: int, code: str) -> GuildTemplate:
        """Updates the template to the guild's current state."""
        return _template.decode(await self.raw(_template_route("PUT", guild_id, code)))

    async def edit_guild_template(self, guild_id: int, code: str, payload: GuildTemplateEditPayload) -> GuildTemplate:
        return _template.decode(await self.raw(_template_route("PATCH", guild_id, code), json=payload))

    async def delete_guild_template(self, guild_id: int, code: str) -> GuildTemplate:
        return _template.decode(await self.raw(_template_route("DELETE", guild_id, code)))


def _template_route(method: str, guild_id: int, code: str) -> Route:
    return Route.of(
        method,
        "/guilds/{guild_id}/templates/{template_code}",
        guild_id=guild_id,
        template_code=code,
    )
