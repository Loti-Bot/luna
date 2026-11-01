"""Explains a channel's permissions for a member or a set of roles, one permission at a time.

Follows Discord's order: @everyone and role permissions, then the server owner and
Administrator shortcuts, then the @everyone overwrite, the combined role overwrites, and the
member overwrite. Each step that changes a permission becomes its reason.
"""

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
    for p in Permissions:
        if everyone & p:
            state[p] = (True, "granted to @everyone")
            continue
        granting = [r.name for r in roles if r.permissions & p]
        state[p] = (True, f"granted by role {', '.join(granting)}") if granting else (False, "not granted by any role")
    return state


def _apply(state: _State, allow: int, deny: int, label: str) -> None:
    for p in Permissions:
        if deny & p:
            state[p] = (False, f"denied by {label}")
        if allow & p:
            state[p] = (True, f"allowed by {label}")


def _apply_roles(state: _State, roles: Sequence[TraceRole], by_id: dict[int, TraceOverwrite]) -> None:
    """Role overwrites act as one: every role's denies apply first, then every role's allows."""
    matched = [(r, o) for r in roles if (o := by_id.get(r.id)) is not None and o.kind != _MEMBER_OVERWRITE]
    for p in Permissions:
        denying = [r.name for r, o in matched if o.deny & p]
        allowing = [r.name for r, o in matched if o.allow & p]
        if allowing:
            state[p] = (True, f"allowed by the overwrite for {', '.join(allowing)}")
        elif denying:
            state[p] = (False, f"denied by the overwrite for {', '.join(denying)}")


def trace(
    *,
    guild_id: int,
    owner_id: int,
    everyone: int,
    roles: Sequence[TraceRole],
    overwrites: Sequence[TraceOverwrite],
    member_id: int | None = None,
) -> list[Verdict]:
    """``roles`` are the member's roles (or the roles asked about), without @everyone."""
    if member_id is not None and member_id == owner_id:
        return [Verdict(p, allowed=True, reason="server owner") for p in Permissions]
    state = _from_roles(everyone, roles)
    admin = state[Permissions.ADMINISTRATOR]
    if admin[0]:
        return [Verdict(p, allowed=True, reason=f"Administrator ({admin[1]})") for p in Permissions]
    by_id = {o.id: o for o in overwrites}
    if (base := by_id.get(guild_id)) is not None and base.kind != _MEMBER_OVERWRITE:
        _apply(state, base.allow, base.deny, "the @everyone overwrite")
    _apply_roles(state, roles, by_id)
    if member_id is not None and (own := by_id.get(member_id)) is not None and own.kind == _MEMBER_OVERWRITE:
        _apply(state, own.allow, own.deny, "the member's own overwrite")
    return [Verdict(p, allowed=state[p][0], reason=state[p][1]) for p in Permissions]
