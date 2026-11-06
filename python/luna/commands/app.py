"""Builds application command payloads from the command tree."""

from __future__ import annotations

from collections.abc import Iterable

import msgspec
from msgspec import UNSET, UnsetType

from luna.commands.core import Command, ContextMenu, Group
from luna.commands.params import Choice, OptionType, Parameter
from luna.models.permissions import Permissions

__all__ = ("ApplicationCommandPayload", "CommandOptionPayload", "build_payloads", "payloads_equal")

_GUILD_ONLY_CONTEXTS = [0]
_ALL_CONTEXTS = [0, 1, 2]
_GUILD_INSTALL = [0]
_GUILD_AND_USER_INSTALL = [0, 1]


class ChoicePayload(msgspec.Struct, omit_defaults=True):
    name: str
    value: str | int | float


class CommandOptionPayload(msgspec.Struct, omit_defaults=True, kw_only=True):
    type: int
    name: str
    description: str
    required: bool = False
    choices: list[ChoicePayload] | UnsetType = UNSET
    options: list[CommandOptionPayload] | UnsetType = UNSET
    min_value: float | UnsetType = UNSET
    max_value: float | UnsetType = UNSET
    min_length: int | UnsetType = UNSET
    max_length: int | UnsetType = UNSET
    autocomplete: bool = False
    channel_types: list[int] | UnsetType = UNSET


class ApplicationCommandPayload(msgspec.Struct, omit_defaults=True, kw_only=True):
    name: str
    description: str
    type: int = 1
    options: list[CommandOptionPayload] = msgspec.field(default_factory=list[CommandOptionPayload])
    default_member_permissions: str | None = None
    nsfw: bool = False
    contexts: list[int] | None = None
    integration_types: list[int] | None = None


def _choices(choices: tuple[Choice, ...]) -> list[ChoicePayload] | UnsetType:
    return [ChoicePayload(c.name[:100], c.value) for c in choices[:25]] if choices else UNSET


def _number(v: float | None) -> float | UnsetType:
    # Always a float, so the local copy encodes the same as Discord's after decoding.
    return float(v) if v is not None else UNSET


def _int(v: int | None) -> int | UnsetType:
    return v if v is not None else UNSET


def _parameter(cmd: Command, p: Parameter) -> CommandOptionPayload:
    o = p.option
    return CommandOptionPayload(
        type=int(p.option_type),
        name=p.display_name,
        description=(o.description or p.display_name)[:100],
        required=p.required,
        choices=_choices(p.choices),
        min_value=_number(o.min_value),
        max_value=_number(o.max_value),
        min_length=_int(o.min_length),
        max_length=_int(o.max_length),
        autocomplete=cmd.completes(p),
        channel_types=list(o.channel_types) if o.channel_types else UNSET,
    )


def _options(cmd: Command) -> list[CommandOptionPayload]:
    if isinstance(cmd, Group):
        out: list[CommandOptionPayload] = []
        for child in cmd.unique_children():
            if not child.slash:
                continue
            kind = OptionType.SUB_COMMAND_GROUP if isinstance(child, Group) else OptionType.SUB_COMMAND
            out.append(
                CommandOptionPayload(
                    type=int(kind), name=child.name, description=child.slash_description, options=_options(child)
                )
            )
        return out
    params = [_parameter(cmd, p) for p in cmd.parameters]
    # Discord rejects optional options placed before required ones.
    return sorted(params, key=lambda o: not o.required)


def _visible_to(cmd: Command) -> Permissions | None:
    """The permissions a member needs to see ``cmd`` in Discord's command list.

    Discord reads ``default_member_permissions`` only on top-level commands, so a group without
    its own needs whatever every slash subcommand needs. One unrestricted subcommand keeps the
    group visible to everyone.
    """
    if cmd.default_member_permissions is not None or not isinstance(cmd, Group):
        return cmd.default_member_permissions
    shared: Permissions | None = None
    for child in cmd.unique_children():
        if not child.slash:
            continue
        needed = _visible_to(child)
        if needed is None:
            return None
        shared = needed if shared is None else Permissions(shared & needed)
    return shared or None


def to_payload(cmd: Command) -> ApplicationCommandPayload:
    perms = _visible_to(cmd)
    menu = isinstance(cmd, ContextMenu)
    return ApplicationCommandPayload(
        name=cmd.name,
        # Discord requires an empty description on menus.
        description="" if menu else cmd.slash_description,
        type=cmd.type if menu else 1,
        options=[] if menu else _options(cmd),
        default_member_permissions=str(perms.value) if perms is not None else None,
        nsfw=cmd.nsfw,
        contexts=_GUILD_ONLY_CONTEXTS if cmd.guild_only else _ALL_CONTEXTS,
        integration_types=_GUILD_AND_USER_INSTALL if cmd.user_install else _GUILD_INSTALL,
    )


def build_payloads(commands: Iterable[Command]) -> dict[int | None, list[ApplicationCommandPayload]]:
    """Payloads per scope: ``None`` is global, an int is a guild id."""
    scopes: dict[int | None, list[ApplicationCommandPayload]] = {}
    for cmd in commands:
        if not (cmd.slash or isinstance(cmd, ContextMenu)) or cmd.parent is not None:
            continue
        payload = to_payload(cmd)
        for scope in cmd.guild_ids or (None,):
            scopes.setdefault(scope, []).append(payload)
    return scopes


_encoder = msgspec.json.Encoder(order="sorted")
_decoder = msgspec.json.Decoder(list[ApplicationCommandPayload], strict=False)


def payloads_equal(local: list[ApplicationCommandPayload], remote_json: bytes) -> bool:
    """Compares against Discord's copy so unchanged commands are not re-uploaded on every start."""
    try:
        remote = _decoder.decode(remote_json)
    except msgspec.DecodeError:
        return False

    def canonical(items: list[ApplicationCommandPayload]) -> bytes:
        return _encoder.encode(sorted(items, key=lambda c: (c.type, c.name)))

    return canonical(local) == canonical(remote)
