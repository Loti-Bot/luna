from __future__ import annotations

import inspect
import re
import time
from collections import OrderedDict
from collections.abc import Awaitable, Callable, Sequence
from copy import copy
from dataclasses import dataclass, field
from enum import Enum
from typing import TYPE_CHECKING, ClassVar, Protocol, Self, cast, override

from luna._introspect import parameters as raw_parameters
from luna.commands.errors import (
    BadArgument,
    CheckFailure,
    CommandError,
    CommandOnCooldown,
    MissingArgument,
    MissingPermissions,
    NoPrivateMessage,
    NotOwner,
)
from luna.commands.params import Choice, OptionType, Parameter, resolve_parameter
from luna.commands.view import StringView
from luna.models import InteractionData, InteractionOption, Resolved
from luna.models.permissions import Permissions

if TYPE_CHECKING:
    from luna.commands.context import BotLike, Context

__all__ = (
    "BucketType",
    "Check",
    "Command",
    "ContextMenu",
    "Cooldown",
    "Group",
    "bot_has_permissions",
    "check",
    "command",
    "cooldown",
    "group",
    "guild_only",
    "has_permissions",
    "hybrid_command",
    "hybrid_group",
    "message_command",
    "slash_command",
    "user_command",
    "user_installable",
)

type AnyContext = Context[BotLike]
type Callback = Callable[..., Awaitable[None]]
type Check = Callable[[AnyContext], bool | Awaitable[bool]]
type ErrorHandler = Callable[[AnyContext, CommandError], Awaitable[None]]
type Completer = Callable[..., Awaitable[Sequence[Choice]]]

_COMPLETABLE = frozenset({OptionType.STRING, OptionType.INTEGER, OptionType.NUMBER})


class _CogCheck(Protocol):
    async def cog_check(self, ctx: AnyContext) -> bool: ...


_SLASH_NAME = re.compile(r"[-_\w]{1,32}")
_DEFAULT_DESCRIPTION = "No description provided."
_MAX_MENU_NAME = 32


def validate_slash_name(name: str) -> None:
    if not _SLASH_NAME.fullmatch(name) or name != name.lower():
        msg = f"slash command name {name!r} must be 1-32 lowercase letters, digits, '-' or '_'"
        raise ValueError(msg)


class BucketType(Enum):
    GLOBAL = "global"
    USER = "user"
    MEMBER = "member"
    GUILD = "guild"
    CHANNEL = "channel"

    def key(self, ctx: AnyContext) -> tuple[int, int]:
        match self:
            case BucketType.GLOBAL:
                return (0, 0)
            case BucketType.USER:
                return (ctx.author.id, 0)
            case BucketType.MEMBER:
                return (ctx.guild_id or 0, ctx.author.id)
            case BucketType.GUILD:
                return (ctx.guild_id or ctx.channel_id, 0)
            case BucketType.CHANNEL:
                return (ctx.channel_id, 0)


@dataclass(slots=True)
class Cooldown:
    """``rate`` uses per ``per`` seconds per bucket. Idle buckets are forgotten, oldest first,
    beyond ``max_buckets`` so a cooldown on a popular command cannot grow without bound."""

    rate: int
    per: float
    bucket: BucketType = BucketType.USER
    max_buckets: int = 10_000
    _windows: OrderedDict[tuple[int, int], list[float]] = field(
        default_factory=OrderedDict[tuple[int, int], list[float]]
    )

    def hit(self, ctx: AnyContext, now: float | None = None) -> float | None:
        """Records a use. Returns seconds to wait if the bucket is exhausted."""
        now = time.monotonic() if now is None else now
        key = self.bucket.key(ctx)
        window = [used_at for used_at in self._windows.pop(key, []) if now - used_at < self.per]
        if len(window) >= self.rate:
            self._windows[key] = window
            return self.per - (now - window[0])

        window.append(now)
        self._windows[key] = window
        while len(self._windows) > self.max_buckets:
            _ = self._windows.popitem(last=False)
        return None


class Command:
    """A prefix command, a slash command, or both (hybrid)."""

    name: str
    description: str
    aliases: tuple[str, ...]
    callback: Callback
    prefix: bool
    slash: bool
    guild_ids: tuple[int, ...] | None
    nsfw: bool
    default_member_permissions: Permissions | None
    guild_only: bool
    user_install: bool
    hidden: bool
    checks: list[Check]
    cooldown: Cooldown | None
    parent: Group | None
    binding: object | None
    in_cog: bool
    on_error: ErrorHandler | None
    completers: dict[str, Completer]
    _parameters: tuple[Parameter, ...] | None

    def __init__(
        self,
        callback: Callback,
        *,
        name: str | None = None,
        description: str = "",
        aliases: Sequence[str] = (),
        prefix: bool = True,
        slash: bool = False,
        guild_ids: Sequence[int] | None = None,
        nsfw: bool = False,
        default_member_permissions: Permissions | None = None,
        guild_only: bool = False,
        hidden: bool = False,
    ) -> None:
        if not inspect.iscoroutinefunction(callback):
            msg = f"command callback {callback!r} must be an async function"
            raise TypeError(msg)
        self.callback = callback
        self.name = name or callback.__name__
        doc = inspect.getdoc(callback)
        self.description = description or (doc.splitlines()[0] if doc else "")
        self.aliases = tuple(aliases)
        self.prefix = prefix
        self.slash = slash
        self.guild_ids = tuple(guild_ids) if guild_ids is not None else None
        self.nsfw = nsfw
        self.default_member_permissions = default_member_permissions
        self.guild_only = guild_only
        self.user_install = False
        self.hidden = hidden
        self.checks = []
        self.cooldown = None
        self.parent = None
        self.binding = None
        self.in_cog = False
        self.on_error = None
        self.completers = {}
        self._parameters = None
        if slash:
            validate_slash_name(self.name)

    @property
    def qualified_name(self) -> str:
        return f"{self.parent.qualified_name} {self.name}" if self.parent else self.name

    @property
    def slash_description(self) -> str:
        return (self.description or _DEFAULT_DESCRIPTION)[:100]

    @property
    def parameters(self) -> tuple[Parameter, ...]:
        if self._parameters is not None:
            return self._parameters

        raw = raw_parameters(self.callback)
        skip = 2 if self.in_cog else 1
        if len(raw) < skip:
            msg = f"{self.qualified_name}: callback must accept {'self, ' if self.in_cog else ''}ctx"
            raise TypeError(msg)

        parameters = tuple(resolve_parameter(parameter) for parameter in raw[skip:])
        if self.slash and any(parameter.kind == "variadic" for parameter in parameters):
            msg = f"{self.qualified_name}: *args parameters are not supported by slash commands"
            raise TypeError(msg)

        self._parameters = parameters
        return parameters

    def error(self, handler: ErrorHandler) -> ErrorHandler:
        """Registers a handler for errors raised by this command."""
        self.on_error = handler
        return handler

    def autocomplete(self, param: str) -> Callable[[Completer], Completer]:
        """Registers a completer for ``param``, called as ``(self, ctx, current)`` in a cog or
        ``(ctx, current)`` outside one, returning up to 25 :class:`Choice` objects.

        ``param`` is the Python parameter name. Unlike ``Option(autocomplete=...)`` the completer
        can be a cog method, so it reaches the cog's injected resources.
        """

        def decorator(completer: Completer) -> Completer:
            if not inspect.iscoroutinefunction(completer):
                msg = f"autocomplete callback {completer!r} must be an async function"
                raise TypeError(msg)
            self.completers[param] = completer
            return completer

        return decorator

    def completes(self, p: Parameter) -> bool:
        """Whether Discord should send autocomplete interactions for ``p``."""
        if p.choices or p.option_type not in _COMPLETABLE:
            return False
        return p.name in self.completers or p.option.autocomplete is not None

    async def complete(self, ctx: AnyContext, option: str, current: str) -> Sequence[Choice]:
        """Suggestions for the slash option named ``option`` while the user has typed ``current``."""
        parameter = next((parameter for parameter in self.parameters if parameter.display_name == option), None)
        if parameter is None or not self.completes(parameter):
            return ()

        completer = self.completers.get(parameter.name)
        if completer is None:
            assert parameter.option.autocomplete is not None
            return await parameter.option.autocomplete(ctx, current)
        if self.binding is not None:
            return await completer(self.binding, ctx, current)
        return await completer(ctx, current)

    def bind(self, instance: object) -> Self:
        bound = copy(self)
        bound.binding = instance
        bound.checks = list(self.checks)
        return bound

    def lineage(self) -> list[Command]:
        """The groups this command sits in, outermost first, then the command itself."""
        chain: list[Command] = [self]
        while chain[0].parent is not None:
            chain.insert(0, chain[0].parent)
        return chain

    async def run_checks(self, ctx: AnyContext, *, cooldown: bool = True) -> None:
        """Raises unless ``ctx`` may run this command.

        A group's ``guild_only`` covers everything inside it, as it already does for its slash
        commands. A group's checks guard only the group itself unless it was made with
        ``checks_cover_subcommands=True``; then a check on ``admin`` also guards ``admin purge``.
        ``cooldown=False`` asks the question without spending a use, for callers that only want to
        know (autocomplete).
        """
        lineage = self.lineage()
        if ctx.guild_id is None and any(command.guild_only for command in lineage):
            raise NoPrivateMessage

        # hasattr, not isinstance against a runtime Protocol: that check costs ~10 µs per command.
        if hasattr(self.binding, "cog_check") and not await cast("_CogCheck", self.binding).cog_check(ctx):
            msg = "the cog check failed"
            raise CheckFailure(msg)

        for command in lineage:
            if command is not self and not (isinstance(command, Group) and command.checks_cover_subcommands):
                continue
            for predicate in command.checks:
                outcome = predicate(ctx)
                passed = await outcome if not isinstance(outcome, bool) else outcome
                if not passed:
                    msg = f"a check for {command.qualified_name} failed"
                    raise CheckFailure(msg)

        if not cooldown or self.cooldown is None:
            return
        retry_after = self.cooldown.hit(ctx)
        if retry_after is not None:
            raise CommandOnCooldown(retry_after)

    async def parse_text(self, ctx: AnyContext, view: StringView) -> tuple[list[object], dict[str, object]]:
        args: list[object] = []
        kwargs: dict[str, object] = {}

        for parameter in self.parameters:
            if parameter.kind == "variadic":
                while (word := view.get_word()) is not None:
                    args.append(await parameter.convert_text(ctx, word))
                continue

            # A quoted empty word is still an argument; an empty rest of the line is not.
            text = view.get_word() if parameter.kind == "positional" else view.rest() or None
            if text is not None:
                value = await parameter.convert_text(ctx, text)
            elif parameter.required:
                raise MissingArgument(parameter.display_name)
            else:
                value = parameter.default

            if parameter.kind == "rest":
                kwargs[parameter.name] = value
            else:
                args.append(value)

        return args, kwargs

    async def parse_options(
        self, ctx: AnyContext, options: Sequence[InteractionOption], resolved: Resolved | None
    ) -> tuple[list[object], dict[str, object]]:
        by_name = {option.name: option for option in options}
        args: list[object] = []
        kwargs: dict[str, object] = {}

        for parameter in self.parameters:
            option = by_name.get(parameter.display_name)
            if option is not None and option.value is not None:
                value = await parameter.convert_option(ctx, option.value, resolved)
            elif parameter.required:
                raise MissingArgument(parameter.display_name)
            else:
                value = parameter.default

            if parameter.kind == "rest":
                kwargs[parameter.name] = value
            else:
                args.append(value)

        return args, kwargs

    async def invoke(self, ctx: AnyContext, args: Sequence[object], kwargs: dict[str, object]) -> None:
        if self.binding is not None:
            await self.callback(self.binding, ctx, *args, **kwargs)
        else:
            await self.callback(ctx, *args, **kwargs)

    @override
    def __repr__(self) -> str:
        kinds = "hybrid" if self.prefix and self.slash else "slash" if self.slash else "prefix"
        return f"<{type(self).__name__} {self.qualified_name!r} {kinds}>"


class Group(Command):
    children: dict[str, Command]
    invoke_without_command: bool
    #: Off by default: a group is often stricter than some of its subcommands, such as a ``list`` for everyone.
    checks_cover_subcommands: bool

    def __init__(
        self,
        callback: Callback,
        *,
        name: str | None = None,
        description: str = "",
        aliases: Sequence[str] = (),
        prefix: bool = True,
        slash: bool = False,
        guild_ids: Sequence[int] | None = None,
        default_member_permissions: Permissions | None = None,
        guild_only: bool = False,
        invoke_without_command: bool = False,
        checks_cover_subcommands: bool = False,
    ) -> None:
        super().__init__(
            callback,
            name=name,
            description=description,
            aliases=aliases,
            prefix=prefix,
            slash=slash,
            guild_ids=guild_ids,
            default_member_permissions=default_member_permissions,
            guild_only=guild_only,
        )
        self.children = {}
        self.invoke_without_command = invoke_without_command
        self.checks_cover_subcommands = checks_cover_subcommands

    def add(self, cmd: Command) -> Command:
        if self.slash:
            cmd.slash = True
            validate_slash_name(cmd.name)

        cmd.prefix = cmd.prefix and self.prefix
        cmd.parent = self
        cmd.in_cog = self.in_cog

        for key in (cmd.name, *cmd.aliases):
            if key in self.children:
                msg = f"{self.qualified_name} already has a subcommand {key!r}"
                raise ValueError(msg)
            self.children[key] = cmd

        return cmd

    def command(
        self, name: str | None = None, *, description: str = "", aliases: Sequence[str] = ()
    ) -> Callable[[Callback], Command]:
        def decorator(callback: Callback) -> Command:
            return self.add(
                Command(
                    callback, name=name, description=description, aliases=aliases, prefix=self.prefix, slash=self.slash
                )
            )

        return decorator

    def group(
        self, name: str | None = None, *, description: str = "", invoke_without_command: bool = False
    ) -> Callable[[Callback], Group]:
        def decorator(callback: Callback) -> Group:
            sub = Group(
                callback,
                name=name,
                description=description,
                prefix=self.prefix,
                slash=self.slash,
                invoke_without_command=invoke_without_command,
            )
            _ = self.add(sub)
            return sub

        return decorator

    def unique_children(self) -> list[Command]:
        seen: dict[int, Command] = {}
        for child in self.children.values():
            _ = seen.setdefault(id(child), child)
        return list(seen.values())

    @override
    def bind(self, instance: object) -> Self:
        bound = super().bind(instance)
        bound.children = {}

        bound_by_id: dict[int, Command] = {}
        for key, child in self.children.items():
            bound_child = bound_by_id.get(id(child))
            if bound_child is None:
                bound_child = bound_by_id[id(child)] = child.bind(instance)
                bound_child.parent = bound
            bound.children[key] = bound_child

        return bound


class ContextMenu(Command):
    """An entry in the Apps menu of a user (``USER``) or a message (``MESSAGE``).

    The callback takes ``ctx`` and the target, a :class:`~luna.models.User` or a
    :class:`~luna.models.Message`. The name shows as written, spaces and capitals included.
    Menus never run from text and stay out of help listings.
    """

    USER: ClassVar[int] = 2
    MESSAGE: ClassVar[int] = 3

    type: int

    def __init__(
        self,
        callback: Callback,
        *,
        type: int,  # noqa: A002 - Discord's name for the command type
        name: str,
        guild_ids: Sequence[int] | None = None,
        nsfw: bool = False,
        default_member_permissions: Permissions | None = None,
        guild_only: bool = False,
    ) -> None:
        if not 1 <= len(name) <= _MAX_MENU_NAME:
            msg = f"context menu name {name!r} must be 1-32 characters"
            raise ValueError(msg)
        super().__init__(
            callback,
            name=name,
            prefix=False,
            guild_ids=guild_ids,
            nsfw=nsfw,
            default_member_permissions=default_member_permissions,
            guild_only=guild_only,
            hidden=True,
        )
        self.type = type
        self._parameters: tuple[Parameter, ...] | None = ()

    async def parse_target(self, data: InteractionData) -> tuple[list[object], dict[str, object]]:
        resolved = data.resolved
        target_id = data.target_id

        target: object | None = None
        if resolved is not None and target_id is not None:
            target = (resolved.users if self.type == ContextMenu.USER else resolved.messages).get(target_id)
        if target is None:
            raise BadArgument("target", "Discord didn't send what this menu was used on")
        return [target], {}


def command(
    name: str | None = None,
    *,
    description: str = "",
    aliases: Sequence[str] = (),
    guild_ids: Sequence[int] | None = None,
    hidden: bool = False,
    guild_only: bool = False,
) -> Callable[[Callback], Command]:
    """A prefix-only command."""

    def decorator(callback: Callback) -> Command:
        return Command(
            callback,
            name=name,
            description=description,
            aliases=aliases,
            guild_ids=guild_ids,
            hidden=hidden,
            guild_only=guild_only,
        )

    return decorator


def slash_command(
    name: str | None = None,
    *,
    description: str = "",
    guild_ids: Sequence[int] | None = None,
    nsfw: bool = False,
    default_member_permissions: Permissions | None = None,
    guild_only: bool = False,
) -> Callable[[Callback], Command]:
    def decorator(callback: Callback) -> Command:
        return Command(
            callback,
            name=name,
            description=description,
            prefix=False,
            slash=True,
            guild_ids=guild_ids,
            nsfw=nsfw,
            default_member_permissions=default_member_permissions,
            guild_only=guild_only,
        )

    return decorator


def hybrid_command(
    name: str | None = None,
    *,
    description: str = "",
    aliases: Sequence[str] = (),
    guild_ids: Sequence[int] | None = None,
    nsfw: bool = False,
    default_member_permissions: Permissions | None = None,
    guild_only: bool = False,
) -> Callable[[Callback], Command]:
    """Available as both ``!name`` and ``/name`` from one definition."""

    def decorator(callback: Callback) -> Command:
        return Command(
            callback,
            name=name,
            description=description,
            aliases=aliases,
            prefix=True,
            slash=True,
            guild_ids=guild_ids,
            nsfw=nsfw,
            default_member_permissions=default_member_permissions,
            guild_only=guild_only,
        )

    return decorator


def group(
    name: str | None = None,
    *,
    description: str = "",
    aliases: Sequence[str] = (),
    invoke_without_command: bool = False,
    guild_ids: Sequence[int] | None = None,
    checks_cover_subcommands: bool = False,
) -> Callable[[Callback], Group]:
    def decorator(callback: Callback) -> Group:
        return Group(
            callback,
            name=name,
            description=description,
            aliases=aliases,
            guild_ids=guild_ids,
            invoke_without_command=invoke_without_command,
            checks_cover_subcommands=checks_cover_subcommands,
        )

    return decorator


def hybrid_group(
    name: str | None = None,
    *,
    description: str = "",
    aliases: Sequence[str] = (),
    invoke_without_command: bool = False,
    guild_ids: Sequence[int] | None = None,
    default_member_permissions: Permissions | None = None,
    guild_only: bool = False,
    checks_cover_subcommands: bool = False,
) -> Callable[[Callback], Group]:
    """A group usable as ``!name sub`` and ``/name sub``. Discord does not run the group itself
    for slash invocations, only its subcommands."""

    def decorator(callback: Callback) -> Group:
        return Group(
            callback,
            name=name,
            description=description,
            aliases=aliases,
            prefix=True,
            slash=True,
            guild_ids=guild_ids,
            invoke_without_command=invoke_without_command,
            default_member_permissions=default_member_permissions,
            guild_only=guild_only,
            checks_cover_subcommands=checks_cover_subcommands,
        )

    return decorator


def user_command(
    name: str,
    *,
    guild_ids: Sequence[int] | None = None,
    default_member_permissions: Permissions | None = None,
    guild_only: bool = False,
) -> Callable[[Callback], ContextMenu]:
    """A menu entry on users, called as ``(ctx, user)``."""

    def decorator(callback: Callback) -> ContextMenu:
        return ContextMenu(
            callback,
            type=ContextMenu.USER,
            name=name,
            guild_ids=guild_ids,
            default_member_permissions=default_member_permissions,
            guild_only=guild_only,
        )

    return decorator


def message_command(
    name: str,
    *,
    guild_ids: Sequence[int] | None = None,
    default_member_permissions: Permissions | None = None,
    guild_only: bool = False,
) -> Callable[[Callback], ContextMenu]:
    """A menu entry on messages, called as ``(ctx, message)``."""

    def decorator(callback: Callback) -> ContextMenu:
        return ContextMenu(
            callback,
            type=ContextMenu.MESSAGE,
            name=name,
            guild_ids=guild_ids,
            default_member_permissions=default_member_permissions,
            guild_only=guild_only,
        )

    return decorator


def check[C: Command](predicate: Check) -> Callable[[C], C]:
    """Adds a predicate run before the command. Apply it above ``@command``."""

    def decorator(cmd: C) -> C:
        cmd.checks.append(predicate)
        return cmd

    return decorator


def guild_only[C: Command]() -> Callable[[C], C]:
    def decorator(cmd: C) -> C:
        cmd.guild_only = True
        return cmd

    return decorator


def user_installable[C: Command]() -> Callable[[C], C]:
    """Lets people add the command to their own account and use it anywhere: in servers
    without the bot, in DMs and in group DMs. Only top-level slash commands and menus.

    The bot is usually not in those places, so the command can't rely on the cache, and the
    guild's settings may not exist. Turn on User Install for the application as well.
    """

    def decorator(cmd: C) -> C:
        cmd.user_install = True
        return cmd

    return decorator


def has_permissions[C: Command](permissions: Permissions) -> Callable[[C], C]:
    """Requires the author to hold ``permissions`` in a server channel. Never passes in DMs."""

    def predicate(ctx: AnyContext) -> bool:
        if ctx.guild_id is None:
            raise NoPrivateMessage
        missing = Permissions(permissions & ~ctx.permissions)
        if missing:
            raise MissingPermissions(missing)
        return True

    def decorator(cmd: C) -> C:
        cmd.checks.append(predicate)
        if (cmd.slash or isinstance(cmd, ContextMenu)) and cmd.default_member_permissions is None:
            cmd.default_member_permissions = permissions
        return cmd

    return decorator


def is_owner[C: Command]() -> Callable[[C], C]:
    """Lets only the bot's owners (``Bot.owner_ids``) run the command."""

    def predicate(ctx: AnyContext) -> bool:
        if ctx.author.id not in ctx.bot.owner_ids:
            raise NotOwner
        return True

    return check(predicate)


def bot_has_permissions[C: Command](permissions: Permissions) -> Callable[[C], C]:
    def predicate(ctx: AnyContext) -> bool:
        if ctx.guild_id is None:
            raise NoPrivateMessage
        missing = Permissions(permissions & ~ctx.bot_permissions)
        if missing:
            raise MissingPermissions(missing)
        return True

    return check(predicate)


def cooldown[C: Command](rate: int, per: float, bucket: BucketType = BucketType.USER) -> Callable[[C], C]:
    def decorator(cmd: C) -> C:
        cmd.cooldown = Cooldown(rate, per, bucket)
        return cmd

    return decorator
