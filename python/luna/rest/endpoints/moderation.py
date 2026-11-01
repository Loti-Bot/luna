"""Bans, pruning, incident actions, the audit log and auto moderation."""

from __future__ import annotations

from collections.abc import Sequence

from luna.models import (
    AuditLog,
    AutoModRule,
    AutoModRuleCreatePayload,
    AutoModRuleEditPayload,
    Ban,
    BanPayload,
    BulkBanPayload,
    BulkBanResult,
    IncidentActionsPayload,
    IncidentsData,
    Model,
    PrunePayload,
)
from luna.rest.route import Route
from luna.rest.transport import Transport, decoder, query

__all__ = ("ModerationEndpoints",)


class _Pruned(Model, kw_only=True):
    pruned: int | None = None


_ban = decoder(Ban)
_bans = decoder(list[Ban])
_bulk_ban = decoder(BulkBanResult)
_pruned = decoder(_Pruned)
_incidents = decoder(IncidentsData)
_audit_log = decoder(AuditLog)
_rule = decoder(AutoModRule)
_rules = decoder(list[AutoModRule])


class ModerationEndpoints(Transport):
    __slots__: tuple[str, ...] = ()

    async def get_bans(
        self,
        guild_id: int,
        *,
        limit: int | None = None,
        before: int | None = None,
        after: int | None = None,
    ) -> list[Ban]:
        """Ordered by user id. If both ``before`` and ``after`` are given, Discord uses ``before``."""
        route = Route.of("GET", "/guilds/{guild_id}/bans", guild_id=guild_id)
        return _bans.decode(await self.raw(route, query=query(limit=limit, before=before, after=after)))

    async def get_ban(self, guild_id: int, user_id: int) -> Ban:
        return _ban.decode(await self.raw(_ban_route("GET", guild_id, user_id)))

    async def ban(
        self, guild_id: int, user_id: int, payload: BanPayload | None = None, *, reason: str | None = None
    ) -> None:
        _ = await self.raw(_ban_route("PUT", guild_id, user_id), json=payload or BanPayload(), reason=reason)

    async def unban(self, guild_id: int, user_id: int, *, reason: str | None = None) -> None:
        _ = await self.raw(_ban_route("DELETE", guild_id, user_id), reason=reason)

    async def bulk_ban(self, guild_id: int, payload: BulkBanPayload, *, reason: str | None = None) -> BulkBanResult:
        route = Route.of("POST", "/guilds/{guild_id}/bulk-ban", guild_id=guild_id)
        return _bulk_ban.decode(await self.raw(route, json=payload, reason=reason))

    async def get_prune_count(
        self, guild_id: int, *, days: int | None = None, include_roles: Sequence[int] = ()
    ) -> int:
        """How many members a prune with these settings would remove."""
        route = Route.of("GET", "/guilds/{guild_id}/prune", guild_id=guild_id)
        roles = ",".join(str(role) for role in include_roles) or None
        body = await self.raw(route, query=query(days=days, include_roles=roles))
        return _pruned.decode(body).pruned or 0

    async def begin_prune(self, guild_id: int, payload: PrunePayload, *, reason: str | None = None) -> int | None:
        """Returns the number pruned, or ``None`` when ``compute_prune_count`` was false."""
        route = Route.of("POST", "/guilds/{guild_id}/prune", guild_id=guild_id)
        return _pruned.decode(await self.raw(route, json=payload, reason=reason)).pruned

    async def edit_incident_actions(
        self, guild_id: int, payload: IncidentActionsPayload, *, reason: str | None = None
    ) -> IncidentsData:
        route = Route.of("PUT", "/guilds/{guild_id}/incident-actions", guild_id=guild_id)
        return _incidents.decode(await self.raw(route, json=payload, reason=reason))

    async def get_audit_log(
        self,
        guild_id: int,
        *,
        user_id: int | None = None,
        action_type: int | None = None,
        before: int | None = None,
        after: int | None = None,
        limit: int | None = None,
    ) -> AuditLog:
        """Newest first with ``before``, oldest first with ``after``."""
        route = Route.of("GET", "/guilds/{guild_id}/audit-logs", guild_id=guild_id)
        params = query(user_id=user_id, action_type=action_type, before=before, after=after, limit=limit)
        return _audit_log.decode(await self.raw(route, query=params))

    async def get_automod_rules(self, guild_id: int) -> list[AutoModRule]:
        route = Route.of("GET", "/guilds/{guild_id}/auto-moderation/rules", guild_id=guild_id)
        return _rules.decode(await self.raw(route))

    async def get_automod_rule(self, guild_id: int, rule_id: int) -> AutoModRule:
        return _rule.decode(await self.raw(_rule_route("GET", guild_id, rule_id)))

    async def create_automod_rule(
        self, guild_id: int, payload: AutoModRuleCreatePayload, *, reason: str | None = None
    ) -> AutoModRule:
        route = Route.of("POST", "/guilds/{guild_id}/auto-moderation/rules", guild_id=guild_id)
        return _rule.decode(await self.raw(route, json=payload, reason=reason))

    async def edit_automod_rule(
        self, guild_id: int, rule_id: int, payload: AutoModRuleEditPayload, *, reason: str | None = None
    ) -> AutoModRule:
        route = _rule_route("PATCH", guild_id, rule_id)
        return _rule.decode(await self.raw(route, json=payload, reason=reason))

    async def delete_automod_rule(self, guild_id: int, rule_id: int, *, reason: str | None = None) -> None:
        _ = await self.raw(_rule_route("DELETE", guild_id, rule_id), reason=reason)


def _ban_route(method: str, guild_id: int, user_id: int) -> Route:
    return Route.of(method, "/guilds/{guild_id}/bans/{user_id}", guild_id=guild_id, user_id=user_id)


def _rule_route(method: str, guild_id: int, rule_id: int) -> Route:
    return Route.of(
        method,
        "/guilds/{guild_id}/auto-moderation/rules/{rule_id}",
        guild_id=guild_id,
        rule_id=rule_id,
    )
