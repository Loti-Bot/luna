"""Builds application command payloads from the command tree."""

from __future__ import annotations

import logging
from collections.abc import Callable, Iterable, Iterator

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
    return [
        ChoicePayload(choice.name[:100], choice.value, _localized(localize, choice.name)) for choice in choices[:25]
    ]


def _number(limit: float | None) -> float | UnsetType:
    # Always a float, so the local copy encodes the same as Discord's after decoding.
    return float(limit) if limit is not None else UNSET


def _int(limit: int | None) -> int | UnsetType:
    return limit if limit is not None else UNSET


def _parameter(cmd: Command, parameter: Parameter, localize: Localize | None) -> CommandOptionPayload:
    option = parameter.option

    return CommandOptionPayload(
        type=int(parameter.option_type),
        name=parameter.display_name,
        description=(option.description or parameter.display_name)[:100],
        description_localizations=_localized(localize, option.description or ""),
        required=parameter.required,
        choices=_choices(parameter.choices, localize),
        min_value=_number(option.min_value),
        max_value=_number(option.max_value),
        min_length=_int(option.min_length),
        max_length=_int(option.max_length),
        autocomplete=cmd.completes(parameter),
        channel_types=list(option.channel_types) if option.channel_types else UNSET,
    )


def _subcommand(cmd: Command, localize: Localize | None) -> CommandOptionPayload:
    kind = OptionType.SUB_COMMAND_GROUP if isinstance(cmd, Group) else OptionType.SUB_COMMAND

    return CommandOptionPayload(
        type=int(kind),
        name=cmd.name,
        description=cmd.slash_description,
        description_localizations=_localized(localize, cmd.description),
        options=_options(cmd, localize),
    )


def _options(cmd: Command, localize: Localize | None) -> list[CommandOptionPayload]:
    if isinstance(cmd, Group):
        return [_subcommand(child, localize) for child in cmd.unique_children() if child.slash]

    options = [_parameter(cmd, parameter, localize) for parameter in cmd.parameters]
    # Discord rejects optional options placed before required ones.
    return sorted(options, key=lambda option: not option.required)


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


#: Discord's limit for one command: characters across every name, description and choice value, in the longest wording.
LARGEST_COMMAND = 8000

type _Field = tuple[int, dict[str, str] | None]
"""How long a field is in the default language, and its wording in others."""


def _walk_options(payload: ApplicationCommandPayload) -> Iterator[CommandOptionPayload]:
    pending = list(payload.options)
    while pending:
        option = pending.pop()
        yield option
        pending += option.options or ()


def _fields(payload: ApplicationCommandPayload) -> list[_Field]:
    fields: list[_Field] = [(len(payload.name) + len(payload.description), payload.description_localizations)]

    for option in _walk_options(payload):
        fields.append((len(option.name), None))
        fields.append((len(option.description), option.description_localizations))

        for choice in option.choices or ():
            fields.append((len(str(choice.value)), None))
            fields.append((len(choice.name), choice.name_localizations))

    return fields


def _size(fields: list[_Field], without: frozenset[str]) -> int:
    return sum(
        max((default, *(len(text) for locale, text in (others or {}).items() if locale not in without)))
        for default, others in fields
    )


def payload_size(payload: ApplicationCommandPayload) -> int:
    """What Discord counts against its 8000 characters for one command."""
    return _size(_fields(payload), frozenset())


def _without(wordings: dict[str, str] | None, dropped: frozenset[str]) -> dict[str, str] | None:
    if not wordings:
        return wordings
    return {locale: text for locale, text in wordings.items() if locale not in dropped} or None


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
    for option in _walk_options(payload):
        option.description_localizations = _without(option.description_localizations, dropped)
        for choice in option.choices or ():
            choice.name_localizations = _without(choice.name_localizations, dropped)

    return payload


def to_payload(cmd: Command, localize: Localize | None = None) -> ApplicationCommandPayload:
    permissions = _visible_to(cmd)
    is_menu = isinstance(cmd, ContextMenu)

    payload = ApplicationCommandPayload(
        name=cmd.name,
        # Discord requires an empty description on menus.
        description="" if is_menu else cmd.slash_description,
        type=cmd.type if is_menu else 1,
        options=[] if is_menu else _options(cmd, localize),
        description_localizations=None if is_menu else _localized(localize, cmd.description),
        default_member_permissions=str(permissions.value) if permissions is not None else None,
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

    def canonical(payloads: list[ApplicationCommandPayload]) -> bytes:
        return _encoder.encode(sorted(payloads, key=lambda payload: (payload.type, payload.name)))

    return canonical(local) == canonical(remote)
