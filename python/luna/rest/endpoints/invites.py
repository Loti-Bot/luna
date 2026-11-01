from __future__ import annotations

from collections.abc import Sequence

from luna.models import Invite, InviteCreatePayload, TargetUsersJob, VanityInvite
from luna.models.base import Payload
from luna.rest.route import File, Route
from luna.rest.transport import Transport, decoder, query

__all__ = ("InviteEndpoints",)


class _UserIds(Payload, kw_only=True):
    user_ids: list[int]


_invite = decoder(Invite)
_invites = decoder(list[Invite])
_vanity = decoder(VanityInvite)
_job = decoder(TargetUsersJob)


class InviteEndpoints(Transport):
    """Invites. "Target users" restricts an invite to a list of users."""

    __slots__: tuple[str, ...] = ()

    async def get_invite(
        self,
        code: str,
        *,
        with_counts: bool | None = None,
        guild_scheduled_event_id: int | None = None,
    ) -> Invite:
        route = Route.of("GET", "/invites/{invite_code}", invite_code=code)
        params = query(with_counts=with_counts, guild_scheduled_event_id=guild_scheduled_event_id)
        return _invite.decode(await self.raw(route, query=params))

    async def delete_invite(self, code: str, *, reason: str | None = None) -> Invite:
        route = Route.of("DELETE", "/invites/{invite_code}", invite_code=code)
        return _invite.decode(await self.raw(route, reason=reason))

    async def get_channel_invites(self, channel_id: int) -> list[Invite]:
        route = Route.of("GET", "/channels/{channel_id}/invites", channel_id=channel_id)
        return _invites.decode(await self.raw(route))

    async def create_channel_invite(
        self,
        channel_id: int,
        payload: InviteCreatePayload | None = None,
        *,
        target_users: Sequence[int] = (),
        reason: str | None = None,
    ) -> Invite:
        """Creates an invite. ``target_users`` uploads the allowed users as a CSV file, which
        Discord processes asynchronously; see :meth:`get_invite_target_users_job`."""
        route = Route.of("POST", "/channels/{channel_id}/invites", channel_id=channel_id)
        body = payload or InviteCreatePayload()
        files = {"target_users_file": _users_csv(target_users)} if target_users else {}
        return _invite.decode(await self.raw(route, json=body, files=files, reason=reason))

    async def get_guild_invites(self, guild_id: int) -> list[Invite]:
        route = Route.of("GET", "/guilds/{guild_id}/invites", guild_id=guild_id)
        return _invites.decode(await self.raw(route))

    async def get_vanity_invite(self, guild_id: int) -> VanityInvite:
        route = Route.of("GET", "/guilds/{guild_id}/vanity-url", guild_id=guild_id)
        return _vanity.decode(await self.raw(route))

    async def get_invite_target_users(self, code: str) -> list[int]:
        route = Route.of("GET", "/invites/{invite_code}/target-users", invite_code=code)
        return _parse_users_csv(await self.raw(route))

    async def set_invite_target_users(self, code: str, user_ids: Sequence[int]) -> None:
        """Replaces the allowed users. Processed asynchronously, like :meth:`create_channel_invite`."""
        route = Route.of("PUT", "/invites/{invite_code}/target-users", invite_code=code)
        _ = await self.raw(route, files={"target_users_file": _users_csv(user_ids)})

    async def add_invite_target_user(self, code: str, user_id: int) -> None:
        _ = await self.raw(_target_user_route("PUT", code, user_id))

    async def remove_invite_target_user(self, code: str, user_id: int) -> None:
        _ = await self.raw(_target_user_route("DELETE", code, user_id))

    async def bulk_add_invite_target_users(self, code: str, user_ids: Sequence[int]) -> None:
        """At most 1000 users per call."""
        route = Route.of("POST", "/invites/{invite_code}/target-users/bulk-add", invite_code=code)
        _ = await self.raw(route, json=_UserIds(user_ids=list(user_ids)))

    async def bulk_remove_invite_target_users(self, code: str, user_ids: Sequence[int]) -> None:
        """At most 1000 users per call."""
        route = Route.of("POST", "/invites/{invite_code}/target-users/bulk-delete", invite_code=code)
        _ = await self.raw(route, json=_UserIds(user_ids=list(user_ids)))

    async def get_invite_target_users_job(self, code: str) -> TargetUsersJob:
        route = Route.of("GET", "/invites/{invite_code}/target-users/job-status", invite_code=code)
        return _job.decode(await self.raw(route))


def _target_user_route(method: str, code: str, user_id: int) -> Route:
    return Route.of(
        method,
        "/invites/{invite_code}/target-users/{user_id}",
        invite_code=code,
        user_id=user_id,
    )


def _users_csv(user_ids: Sequence[int]) -> File:
    # Built from ints only, so nothing a caller passes can add rows or columns.
    lines = ["user_id", *(str(int(user_id)) for user_id in user_ids)]
    return File("target_users.csv", ("\n".join(lines) + "\n").encode(), "text/csv")


def _parse_users_csv(body: bytes) -> list[int]:
    rows = (line.strip() for line in body.decode().splitlines())
    return [int(row) for row in rows if row and row != "user_id"]
