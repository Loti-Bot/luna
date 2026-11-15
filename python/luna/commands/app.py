"""Builds application command payloads from the command tree."""

from __future__ import annotations

import logging
from collections.abc import Callable, Iterable

import msgspec
from msgspec import UNSET, UnsetType

from luna.commands.core import Command, ContextMenu, Group
from luna.commands.params import Choice, OptionType, Parameter
from luna.models.permissions import Permissions

__all__ = (
    "LARGEST_COMMAND",
    "ApplicationCommandPayload",
    "CommandOptionPayload",
    "Localize",
    "build_payloads",
    "payload_size",
    "payloads_equal",
)

_log = logging.getLogger("luna.commands")

_GUILD_ONLY_CONTEXTS = [0]
_ALL_CONTEXTS = [0, 1, 2]
_GUILD_INSTALL = [0]
_GUILD_AND_USER_INSTALL = [0, 1]

type Localize = Callable[[str], dict[str, str]]
"""A description or choice name to its wording per Discord locale, such as ``{"de": "...", "es-ES": "..."}``.

Discord then shows each reader the wording for the language their client is set to. Names are left
alone: a localized name changes what people type. Return an empty dict for text with no translation.
"""


class ChoicePayload(msgspec.Struct, omit_defaults=True):
    name: str
    value: str | int | float
    name_localizations: dict[str, str] | None = None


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
    description_localizations: dict[str, str] | None = None


class ApplicationCommandPayload(msgspec.Struct, omit_defaults=True, kw_only=True):
    name: str
    description: str
    type: int = 1
    options: list[CommandOptionPayload] = msgspec.field(default_factory=list[CommandOptionPayload])
    default_member_permissions: str | None = None
    nsfw: bool = False
    contexts: list[int] | None = None
    integration_types: list[int] | None = None
    description_localizations: dict[str, str] | None = None


def _localized(localize: Localize | None, text: str) -> dict[str, str] | None:
    """``text`` in every locale that words it differently, cut to Discord's 100 characters; ``None`` for none."""
    if not localize or not text:
        return None
    found = {locale: wording[:100] for locale, wording in localize(text).items() if wording and wording != text}
    return found or None


def _choices(choices: tuple[Choice, ...], localize: Localize | None) -> list[ChoicePayload] | UnsetType:
    if not choices:
        return UNSET
    return [ChoicePayload(c.name[:100], c.value, _localized(localize, c.name)) for c in choices[:25]]


def _number(v: float | None) -> float | UnsetType:
    # Always a float, so the local copy encodes the same as Discord's after decoding.
    return float(v) if v is not None else UNSET


def _int(v: int | None) -> int | UnsetType:
    return v if v is not None else UNSET


def _parameter(cmd: Command, p: Parameter, localize: Localize | None) -> CommandOptionPayload:
    o = p.option
    return CommandOptionPayload(
        type=int(p.option_type),
        name=p.display_name,
        description=(o.description or p.display_name)[:100],
        description_localizations=_localized(localize, o.description or ""),
        required=p.required,
        choices=_choices(p.choices, localize),
        min_value=_number(o.min_value),
        max_value=_number(o.max_value),
        min_length=_int(o.min_length),
        max_length=_int(o.max_length),
        autocomplete=cmd.completes(p),
        channel_types=list(o.channel_types) if o.channel_types else UNSET,
    )


def _options(cmd: Command, localize: Localize | None) -> list[CommandOptionPayload]:
    if isinstance(cmd, Group):
        out: list[CommandOptionPayload] = []
        for child in cmd.unique_children():
            if not child.slash:
                continue
            kind = OptionType.SUB_COMMAND_GROUP if isinstance(child, Group) else OptionType.SUB_COMMAND
            out.append(
                CommandOptionPayload(
                    type=int(kind),
                    name=child.name,
                    description=child.slash_description,
                    description_localizations=_localized(localize, child.description),
                    options=_options(child, localize),
                )
            )
        return out
    params = [_parameter(cmd, p, localize) for p in cmd.parameters]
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


#: Discord's limit for one command: every name, description and choice value in it, counting the
#: longest wording of each where there are several languages.
LARGEST_COMMAND = 8000

type _Field = tuple[int, dict[str, str] | None]
"""How long a field is in the default language, and its wording in others."""


def _fields(payload: ApplicationCommandPayload) -> list[_Field]:
    found: list[_Field] = [(len(payload.name) + len(payload.description), payload.description_localizations)]
    pending = list(payload.options)
    while pending:
        option = pending.pop()
        found.append((len(option.name), None))
        found.append((len(option.description), option.description_localizations))
        if isinstance(option.choices, list):
            for choice in option.choices:
                found.append((len(str(choice.value)), None))
                found.append((len(choice.name), choice.name_localizations))
        if isinstance(option.options, list):
            pending += option.options
    return found


def _size(fields: list[_Field], without: frozenset[str]) -> int:
    return sum(
        max((default, *(len(text) for locale, text in (others or {}).items() if locale not in without)))
        for default, others in fields
    )


def payload_size(payload: ApplicationCommandPayload) -> int:
    """What Discord counts against its 8000 characters for one command."""
    return _size(_fields(payload), frozenset())


def _without(found: dict[str, str] | None, dropped: frozenset[str]) -> dict[str, str] | None:
    if not found:
        return found
    return {locale: text for locale, text in found.items() if locale not in dropped} or None


def _fitted(payload: ApplicationCommandPayload) -> ApplicationCommandPayload:
    """``payload`` within Discord's size limit, giving up whole languages for this command when it must.

    A command over the limit makes Discord refuse every command uploaded with it, so a language
    that does not fit is shown in the default one instead. The language that costs most goes first.
    """
    fields = _fields(payload)
    dropped: frozenset[str] = frozenset()
    locales = {locale for _, others in fields for locale in others or {}}
    while _size(fields, dropped) > LARGEST_COMMAND and locales - dropped:
        dropped |= {min(sorted(locales - dropped), key=lambda locale: _size(fields, dropped | {locale}))}
    if not dropped:
        return payload
    _log.warning(
        "/%s is too large for Discord with its wording in %s, which is left out",
        payload.name,
        ", ".join(sorted(dropped)),
    )
    payload.description_localizations = _without(payload.description_localizations, dropped)
    pending = list(payload.options)
    while pending:
        option = pending.pop()
        option.description_localizations = _without(option.description_localizations, dropped)
        if isinstance(option.choices, list):
            for choice in option.choices:
                choice.name_localizations = _without(choice.name_localizations, dropped)
        if isinstance(option.options, list):
            pending += option.options
    return payload


def to_payload(cmd: Command, localize: Localize | None = None) -> ApplicationCommandPayload:
    perms = _visible_to(cmd)
    menu = isinstance(cmd, ContextMenu)
    payload = ApplicationCommandPayload(
        name=cmd.name,
        # Discord requires an empty description on menus.
        description="" if menu else cmd.slash_description,
        type=cmd.type if menu else 1,
        options=[] if menu else _options(cmd, localize),
        description_localizations=None if menu else _localized(localize, cmd.description),
        default_member_permissions=str(perms.value) if perms is not None else None,
        nsfw=cmd.nsfw,
        contexts=_GUILD_ONLY_CONTEXTS if cmd.guild_only else _ALL_CONTEXTS,
        integration_types=_GUILD_AND_USER_INSTALL if cmd.user_install else _GUILD_INSTALL,
    )
    return _fitted(payload)


def build_payloads(
    commands: Iterable[Command], *, localize: Localize | None = None
) -> dict[int | None, list[ApplicationCommandPayload]]:
    """Payloads per scope: ``None`` is global, an int is a guild id.

    With ``localize``, every description and choice name also carries its wording in other languages.
    Fetch Discord's copy with ``with_localizations=true`` before comparing, or it never matches.
    """
    scopes: dict[int | None, list[ApplicationCommandPayload]] = {}
    for cmd in commands:
        if not (cmd.slash or isinstance(cmd, ContextMenu)) or cmd.parent is not None:
            continue
        payload = to_payload(cmd, localize)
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
