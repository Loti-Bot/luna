"""Cogs group commands, listeners and state.

Commands and listeners are collected when the class is defined, not when it is
instantiated, and each instance gets its own bound copies. Lifecycle hooks are async, so a
cog can open connections in ``cog_load`` and close them in ``cog_unload``.
"""

from __future__ import annotations

from collections.abc import Awaitable, Callable
from typing import TYPE_CHECKING, ClassVar, cast

from luna.commands.context import BotLike
from luna.commands.core import Command, Group
from luna.events import Event, Listener

if TYPE_CHECKING:
    from luna.commands.context import Context
    from luna.commands.errors import CommandError

__all__ = ("Cog", "CogListener", "listen")


class CogListener[S, E: Event]:
    __slots__: tuple[str, ...] = ("callback", "event_type")

    event_type: type[E]
    callback: Callable[[S, E], Awaitable[None]]

    def __init__(self, event_type: type[E], callback: Callable[[S, E], Awaitable[None]]) -> None:
        self.event_type = event_type
        self.callback = callback

    def bind(self, instance: object) -> Listener[E]:
        callback = self.callback
        owner = cast("S", instance)

        async def bound(event: E) -> None:
            await callback(owner, event)

        return Listener(self.event_type, bound)


def listen[S, E: Event](event_type: type[E]) -> Callable[[Callable[[S, E], Awaitable[None]]], CogListener[S, E]]:
    """Marks a cog method as a listener: ``@listen(MessageCreate)``."""

    def decorator(fn: Callable[[S, E], Awaitable[None]]) -> CogListener[S, E]:
        return CogListener(event_type, fn)

    return decorator


class Cog[BotT: BotLike = BotLike]:
    """Subclass as ``Cog[MyBot]`` so hooks receive ``Context[MyBot]``."""

    __cog_name__: ClassVar[str]
    __cog_commands__: ClassVar[tuple[Command, ...]]
    __cog_listeners__: ClassVar[tuple[CogListener[object, Event], ...]]

    def __init_subclass__(cls, *, name: str | None = None) -> None:
        super().__init_subclass__()
        cls.__cog_name__ = name or cls.__name__
        commands: dict[str, Command] = {}
        listeners: list[CogListener[object, Event]] = []
        for klass in reversed(cls.__mro__):
            members: dict[str, object] = dict(vars(klass))
            for attr, value in members.items():
                if isinstance(value, Command) and value.parent is None:
                    _mark_in_cog(value)
                    commands[attr] = value
                elif isinstance(value, CogListener):
                    listeners.append(cast("CogListener[object, Event]", value))
        cls.__cog_commands__ = tuple(commands.values())
        cls.__cog_listeners__ = tuple(listeners)

    @property
    def qualified_name(self) -> str:
        return self.__cog_name__

    def bound_commands(self) -> list[Command]:
        return [c.bind(self) for c in self.__cog_commands__]

    def bound_listeners(self) -> list[Listener[Event]]:
        return [listener.bind(self) for listener in self.__cog_listeners__]

    async def cog_load(self) -> None:
        """Called after the cog is added and before its commands become reachable."""

    async def cog_unload(self) -> None:
        """Called after the cog's commands and listeners are removed."""

    async def cog_check(self, ctx: Context[BotT]) -> bool:
        """Runs before every command in the cog. Return False to block the command."""
        del ctx
        return True

    async def cog_command_error(self, ctx: Context[BotT], error: CommandError) -> bool:
        """Return True if the error was handled, which stops it reaching the bot's handler."""
        del ctx, error
        return False


def _mark_in_cog(cmd: Command) -> None:
    cmd.in_cog = True
    if isinstance(cmd, Group):
        for child in cmd.unique_children():
            _mark_in_cog(child)
