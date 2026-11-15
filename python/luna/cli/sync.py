"""``luna commands diff|sync``: compares the bot's application commands with Discord's copy.

The comparison uses the same payloads and equality as :meth:`Bot.sync_commands`, so a scope shown
as in sync here is one a bot start would skip, and ``sync`` without ``--guild`` is that method.
"""

from __future__ import annotations

from dataclasses import dataclass, field

import msgspec

from luna.commands.app import ApplicationCommandPayload, build_payloads, payloads_equal
from luna.rest import Route
from luna.rest.transport import query
from luna.runtime.bot import Bot

__all__ = ("CommandChange", "ScopeDiff", "apply", "format_diff", "plan")

_decoder = msgspec.json.Decoder(list[ApplicationCommandPayload], strict=False)
_encoder = msgspec.json.Encoder(order="sorted")

type _Key = tuple[int, str]

_KIND = {1: "slash", 2: "user", 3: "message", 4: "entry point"}


@dataclass(frozen=True, slots=True)
class CommandChange:
    name: str
    type: int
    fields: tuple[str, ...]
    """Top-level fields that differ, empty for an added or removed command."""


@dataclass(slots=True)
class ScopeDiff:
    guild_id: int | None
    local: list[ApplicationCommandPayload]
    remote_count: int
    in_sync: bool
    added: list[CommandChange] = field(default_factory=list[CommandChange])
    removed: list[CommandChange] = field(default_factory=list[CommandChange])
    changed: list[CommandChange] = field(default_factory=list[CommandChange])

    @property
    def label(self) -> str:
        return "global" if self.guild_id is None else f"guild {self.guild_id}"


def _route(application_id: int, guild_id: int | None) -> Route:
    if guild_id is None:
        return Route.of("GET", "/applications/{application_id}/commands", application_id=application_id)
    return Route.of(
        "GET",
        "/applications/{application_id}/guilds/{guild_id}/commands",
        application_id=application_id,
        guild_id=guild_id,
    )


def _fields(command: ApplicationCommandPayload) -> dict[str, object]:
    # Round-tripped through JSON so nested structs compare by value; defaults are omitted on both sides.
    return msgspec.json.decode(_encoder.encode(command), type=dict[str, object])


def _differing(local: ApplicationCommandPayload, remote: ApplicationCommandPayload) -> tuple[str, ...]:
    mine, theirs = _fields(local), _fields(remote)
    return tuple(sorted(name for name in mine.keys() | theirs.keys() if mine.get(name) != theirs.get(name)))


def _compare(guild_id: int | None, local: list[ApplicationCommandPayload], remote_json: bytes) -> ScopeDiff:
    try:
        remote = _decoder.decode(remote_json)
    except msgspec.DecodeError:
        remote = []
    diff = ScopeDiff(guild_id, local, len(remote), in_sync=payloads_equal(local, remote_json))
    if diff.in_sync:
        return diff
    mine: dict[_Key, ApplicationCommandPayload] = {(c.type, c.name): c for c in local}
    theirs: dict[_Key, ApplicationCommandPayload] = {(c.type, c.name): c for c in remote}
    for key in sorted(mine.keys() | theirs.keys()):
        kind, name = key
        if key not in theirs:
            diff.added.append(CommandChange(name, kind, ()))
        elif key not in mine:
            diff.removed.append(CommandChange(name, kind, ()))
        elif fields := _differing(mine[key], theirs[key]):
            diff.changed.append(CommandChange(name, kind, fields))
    return diff


async def plan(bot: Bot, guild_id: int | None = None) -> list[ScopeDiff]:
    """One entry per scope :meth:`Bot.sync_commands` would visit, or only ``guild_id``'s.

    Needs :meth:`Bot.prepare` to have run, for the application id and the commands cogs add in
    ``setup_hook``.
    """
    scopes = build_payloads(bot.tree, localize=bot.tree.localize)
    if guild_id is not None:
        scopes = {guild_id: scopes.get(guild_id, [])}
    else:
        # The global scope is always compared, so stale global commands show up as removals.
        _ = scopes.setdefault(None, [])
    out: list[ScopeDiff] = []
    for scope, payloads in sorted(scopes.items(), key=lambda item: (item[0] is not None, item[0] or 0)):
        remote = await bot.rest.raw(_route(bot.application_id, scope), query=query(with_localizations=True))
        out.append(_compare(scope, payloads, remote))
    return out


async def apply(bot: Bot, diffs: list[ScopeDiff], *, guild_id: int | None = None) -> list[ScopeDiff]:
    """Uploads the scopes that differ and returns them."""
    pending = [d for d in diffs if not d.in_sync]
    if not pending:
        return []
    if guild_id is None:
        await bot.sync_commands()
    else:
        # sync_commands has no scope filter, so one guild goes through the same bulk overwrite it uses.
        for d in pending:
            _ = await bot.rest.bulk_overwrite_commands(bot.application_id, d.local, d.guild_id)
    return pending


def _kind(change: CommandChange) -> str:
    return "" if change.type == 1 else f" ({_KIND.get(change.type, f'type {change.type}')})"


def format_diff(diffs: list[ScopeDiff]) -> list[str]:
    lines: list[str] = []
    for d in diffs:
        if d.in_sync:
            lines.append(f"{d.label}: in sync ({len(d.local)} command{'' if len(d.local) == 1 else 's'})")
            continue
        lines.append(f"{d.label}: {len(d.local)} local, {d.remote_count} on Discord")
        lines.extend(f"  + {c.name}{_kind(c)}" for c in d.added)
        lines.extend(f"  - {c.name}{_kind(c)}" for c in d.removed)
        lines.extend(f"  ~ {c.name}{_kind(c)}: {', '.join(c.fields)}" for c in d.changed)
        if not (d.added or d.removed or d.changed):
            # payloads_equal decides; this only happens when Discord's copy failed to decode.
            lines.append("  ~ differs (Discord's copy could not be compared field by field)")
    return lines
