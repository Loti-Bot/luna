from __future__ import annotations

from luna.models import ScheduledEvent, ScheduledEventCreatePayload, ScheduledEventEditPayload, ScheduledEventUser
from luna.rest.route import Route
from luna.rest.transport import Transport, decoder, query

__all__ = ("ScheduledEventEndpoints",)

_event = decoder(ScheduledEvent)
_events = decoder(list[ScheduledEvent])
_users = decoder(list[ScheduledEventUser])


class ScheduledEventEndpoints(Transport):
    __slots__: tuple[str, ...] = ()

    async def get_scheduled_events(self, guild_id: int, *, with_user_count: bool | None = None) -> list[ScheduledEvent]:
        route = Route.of("GET", "/guilds/{guild_id}/scheduled-events", guild_id=guild_id)
        return _events.decode(await self.raw(route, query=query(with_user_count=with_user_count)))

    async def get_scheduled_event(
        self, guild_id: int, event_id: int, *, with_user_count: bool | None = None
    ) -> ScheduledEvent:
        route = _event_route("GET", guild_id, event_id)
        return _event.decode(await self.raw(route, query=query(with_user_count=with_user_count)))

    async def create_scheduled_event(
        self, guild_id: int, payload: ScheduledEventCreatePayload, *, reason: str | None = None
    ) -> ScheduledEvent:
        """A guild can have at most 100 scheduled or active events."""
        route = Route.of("POST", "/guilds/{guild_id}/scheduled-events", guild_id=guild_id)
        return _event.decode(await self.raw(route, json=payload, reason=reason))

    async def edit_scheduled_event(
        self, guild_id: int, event_id: int, payload: ScheduledEventEditPayload, *, reason: str | None = None
    ) -> ScheduledEvent:
        route = _event_route("PATCH", guild_id, event_id)
        return _event.decode(await self.raw(route, json=payload, reason=reason))

    async def delete_scheduled_event(self, guild_id: int, event_id: int, *, reason: str | None = None) -> None:
        _ = await self.raw(_event_route("DELETE", guild_id, event_id), reason=reason)

    async def get_scheduled_event_users(
        self,
        guild_id: int,
        event_id: int,
        *,
        limit: int | None = None,
        with_member: bool | None = None,
        before: int | None = None,
        after: int | None = None,
    ) -> list[ScheduledEventUser]:
        """Subscribers ordered by user id, at most 100 per call."""
        route = Route.of(
            "GET",
            "/guilds/{guild_id}/scheduled-events/{event_id}/users",
            guild_id=guild_id,
            event_id=event_id,
        )
        params = query(limit=limit, with_member=with_member, before=before, after=after)
        return _users.decode(await self.raw(route, query=params))


def _event_route(method: str, guild_id: int, event_id: int) -> Route:
    return Route.of(
        method,
        "/guilds/{guild_id}/scheduled-events/{event_id}",
        guild_id=guild_id,
        event_id=event_id,
    )
