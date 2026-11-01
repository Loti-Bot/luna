"""Response shapes reused by several endpoint modules."""

from __future__ import annotations

import msgspec

from luna.models import Member, Role
from luna.models.permissions import Permissions
from luna.rest.transport import decoder

__all__ = ("all_in_guild", "decode_permissions", "in_guild")


def in_guild[T: (Member, Role)](value: T, guild_id: int) -> T:
    """Records ``guild_id`` on a member or role, which Discord leaves out, so its methods work."""
    value.guild_id = guild_id
    return value


def all_in_guild[T: (Member, Role)](values: list[T], guild_id: int) -> list[T]:
    for value in values:
        value.guild_id = guild_id
    return values


class _ComputedPermissions(msgspec.Struct, gc=False):
    permissions: int


_computed = decoder(_ComputedPermissions)


def decode_permissions(body: bytes) -> Permissions:
    """Decodes ``{"permissions": "<bitfield>"}``, the body of every computed-permission route."""
    return Permissions(_computed.decode(body).permissions)
