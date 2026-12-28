from __future__ import annotations

from collections.abc import Iterator, Sequence

from luna.commands.app import Localize
from luna.commands.core import Command, ContextMenu, Group
from luna.commands.params import OptionType
from luna.commands.view import StringView
from luna.models import InteractionData, InteractionOption

__all__ = ("CommandTree",)


class CommandTree:
    """Lookup tables for prefix names (and aliases), slash names and menu names."""

    __slots__: tuple[str, ...] = ("_commands", "_menus", "_prefix", "_slash", "case_insensitive", "localize")

    case_insensitive: bool
    localize: Localize | None
    """Set it to have slash command descriptions and choices shown in each reader's Discord language."""
    _prefix: dict[str, Command]
    _slash: dict[str, Command]
    _menus: dict[tuple[int, str], ContextMenu]
    _commands: list[Command]

    def __init__(self, *, case_insensitive: bool = True) -> None:
        self.case_insensitive = case_insensitive
        self.localize = None
        self._prefix = {}
        self._slash = {}
        self._menus = {}
        self._commands = []

    def _key(self, name: str) -> str:
        return name.lower() if self.case_insensitive else name

    def add(self, cmd: Command) -> None:
        if cmd.prefix:
            for name in (cmd.name, *cmd.aliases):
                key = self._key(name)
                if key in self._prefix:
                    msg = f"a prefix command named {name!r} already exists"
                    raise ValueError(msg)
                self._prefix[key] = cmd

        if cmd.slash:
            if cmd.name in self._slash:
                msg = f"a slash command named {cmd.name!r} already exists"
                raise ValueError(msg)
            self._slash[cmd.name] = cmd

        if isinstance(cmd, ContextMenu):
            if (cmd.type, cmd.name) in self._menus:
                msg = f"a menu named {cmd.name!r} already exists"
                raise ValueError(msg)
            self._menus[cmd.type, cmd.name] = cmd

        self._commands.append(cmd)

    def remove(self, cmd: Command) -> None:
        self._prefix = {name: added for name, added in self._prefix.items() if added is not cmd}
        self._slash = {name: added for name, added in self._slash.items() if added is not cmd}
        self._menus = {key: added for key, added in self._menus.items() if added is not cmd}
        self._commands = [added for added in self._commands if added is not cmd]

    def __iter__(self) -> Iterator[Command]:
        return iter(self._commands)

    def walk(self) -> Iterator[Command]:
        stack = list(reversed(self._commands))
        while stack:
            cmd = stack.pop()
            yield cmd
            if isinstance(cmd, Group):
                stack.extend(reversed(cmd.unique_children()))

    def resolve_prefix(self, view: StringView) -> tuple[Command, str] | None:
        word = view.get_word()
        if word is None:
            return None
        cmd = self._prefix.get(self._key(word))
        if cmd is None:
            return None

        invoked = word
        while isinstance(cmd, Group):
            next_word = view.peek_word()
            child = cmd.children.get(self._key(next_word)) if next_word is not None else None
            if child is None or not child.prefix:
                break
            _ = view.get_word()
            cmd = child
            invoked = f"{invoked} {next_word}"

        return cmd, invoked

    def resolve_menu(self, data: InteractionData) -> ContextMenu | None:
        return self._menus.get((data.type or 0, data.name))

    def resolve_slash(self, data: InteractionData) -> tuple[Command, Sequence[InteractionOption]] | None:
        cmd = self._slash.get(data.name)
        options: Sequence[InteractionOption] = data.options

        while isinstance(cmd, Group):
            sub = next(
                (option for option in options if option.type in {OptionType.SUB_COMMAND, OptionType.SUB_COMMAND_GROUP}),
                None,
            )
            if sub is None:
                return None
            cmd = cmd.children.get(sub.name)
            options = sub.options

        return (cmd, options) if cmd is not None else None
