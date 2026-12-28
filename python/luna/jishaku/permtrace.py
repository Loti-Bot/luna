"""Explains a channel's permissions for a member or a set of roles, one permission at a time."""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass

from luna.models.permissions import Permissions

__all__ = ("TraceOverwrite", "TraceRole", "Verdict", "trace")

_MEMBER_OVERWRITE = 1


@dataclass(frozen=True, slots=True)
class TraceRole:
    id: int
    name: str
    permissions: int


@dataclass(frozen=True, slots=True)
class TraceOverwrite:
    id: int
    kind: int
    """0 for a role, 1 for a member, as Discord sends it."""
    allow: int
    deny: int


@dataclass(frozen=True, slots=True)
class Verdict:
    permission: Permissions
    allowed: bool
    reason: str


type _State = dict[Permissions, tuple[bool, str]]


def _from_roles(everyone: int, roles: Sequence[TraceRole]) -> _State:
    state: _State = {}
    for permission in Permissions:
        if everyone & permission:
            state[permission] = (True, "granted to @everyone")
            continue

        granting = [role.name for role in roles if role.permissions & permission]
        if granting:
            state[permission] = (True, f"granted by role {', '.join(granting)}")
        else:
            state[permission] = (False, "not granted by any role")
    return state


def _apply(state: _State, allow: int, deny: int, label: str) -> None:
    for permission in Permissions:
        if deny & permission:
            state[permission] = (False, f"denied by {label}")
        if allow & permission:
            state[permission] = (True, f"allowed by {label}")


def _apply_roles(state: _State, roles: Sequence[TraceRole], by_id: dict[int, TraceOverwrite]) -> None:
    """Role overwrites act as one: every role's denies apply first, then every role's allows."""
    matched = [
        (role, overwrite)
        for role in roles
        if (overwrite := by_id.get(role.id)) is not None and overwrite.kind != _MEMBER_OVERWRITE
    ]

    for permission in Permissions:
        denying = [role.name for role, overwrite in matched if overwrite.deny & permission]
        allowing = [role.name for role, overwrite in matched if overwrite.allow & permission]
        if allowing:
            state[permission] = (True, f"allowed by the overwrite for {', '.join(allowing)}")
        elif denying:
            state[permission] = (False, f"denied by the overwrite for {', '.join(denying)}")


def trace(
    *,
    guild_id: int,
    owner_id: int,
    everyone: int,
    roles: Sequence[TraceRole],
    overwrites: Sequence[TraceOverwrite],
    member_id: int | None = None,
) -> list[Verdict]:
    """Follows Discord's order, where each step that changes a permission becomes its reason.

    ``roles`` are the member's roles (or the roles asked about), without @everyone.
    """
    if member_id is not None and member_id == owner_id:
        return [Verdict(permission, allowed=True, reason="server owner") for permission in Permissions]

    state = _from_roles(everyone, roles)
    is_admin, admin_reason = state[Permissions.ADMINISTRATOR]
    if is_admin:
        reason = f"Administrator ({admin_reason})"
        return [Verdict(permission, allowed=True, reason=reason) for permission in Permissions]

    by_id = {overwrite.id: overwrite for overwrite in overwrites}
    if (base := by_id.get(guild_id)) is not None and base.kind != _MEMBER_OVERWRITE:
        _apply(state, base.allow, base.deny, "the @everyone overwrite")
    _apply_roles(state, roles, by_id)
    if member_id is not None and (own := by_id.get(member_id)) is not None and own.kind == _MEMBER_OVERWRITE:
        _apply(state, own.allow, own.deny, "the member's own overwrite")

    return [
        Verdict(permission, allowed=state[permission][0], reason=state[permission][1]) for permission in Permissions
    ]
