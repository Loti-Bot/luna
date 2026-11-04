"""Views: message components whose clicks run methods, and keep working after a restart.

A view is routed by ``custom_id`` alone, so nothing has to be stored. Register an instance
with :meth:`luna.Bot.add_view` in ``setup_hook`` and every message carrying its components
keeps working across restarts, rolling deploys and clusters::

    class Tickets(View[MyBot]):
        @button("Open ticket", style=ButtonStyle.SUCCESS)
        async def open(self, ctx: ComponentContext[MyBot]) -> None: ...

        @button("Close", style=ButtonStyle.DANGER, custom_id="tickets:close:{ticket}")
        async def close(self, ctx: ComponentContext[MyBot]) -> None:
            ticket = int(ctx.params["ticket"])

    await channel.send("Need help?", components=Tickets().rows(ticket=42))

Without ``custom_id`` an item's id is ``<ClassName>.<method>``, so renaming either orphans
messages already sent. ``{name}`` placeholders carry per-message state; their values arrive
in :attr:`ComponentContext.params`. Discord caps a rendered id at 100 characters.

One instance handles every click, concurrently, so keep per-click state in the context or
the ``custom_id``, not on the view.
"""

from __future__ import annotations

import itertools
import logging
import re
from collections.abc import Awaitable, Callable, Sequence
from enum import IntEnum
from typing import ClassVar, Literal, cast

import msgspec

from luna.commands.context import BotLike
from luna.errors import LunaError
from luna.models import Interaction, Member, Message, User
from luna.models.components import (
    ActionRow,
    Button,
    ChannelSelect,
    MentionableSelect,
    RoleSelect,
    SelectOption,
    StringSelect,
    UserSelect,
)
from luna.models.expressions import PartialEmoji

__all__ = ("ButtonStyle", "ComponentContext", "View", "ViewItem", "ViewStore", "button", "select")

_log = logging.getLogger("luna.views")

_MAX_ROWS = 5
_ROW_WIDTH = 5
_MAX_CUSTOM_ID = 100
_PLACEHOLDER = re.compile(r"\{([A-Za-z_][A-Za-z0-9_]*)\}")

type SelectKind = Literal["string", "user", "role", "mentionable", "channel"]
type ItemComponent = Button | StringSelect | UserSelect | RoleSelect | MentionableSelect | ChannelSelect


class ButtonStyle(IntEnum):
    """Styles a view button can take. Link and premium buttons have no ``custom_id`` to route."""

    PRIMARY = 1
    SECONDARY = 2
    SUCCESS = 3
    DANGER = 4


class ComponentContext[BotT: BotLike]:
    """One click or selection. Answer it through :attr:`interaction` within 3 seconds."""

    __slots__: tuple[str, ...] = ("bot", "interaction", "params")

    bot: BotT
    interaction: Interaction
    params: dict[str, str]
    """Values of the ``{placeholders}`` in the item's ``custom_id``."""

    def __init__(self, bot: BotT, interaction: Interaction, params: dict[str, str]) -> None:
        self.bot = bot
        self.interaction = interaction
        self.params = params

    @property
    def author(self) -> User:
        author = self.interaction.author
        assert author is not None, "component interactions always have a user"
        return author

    @property
    def member(self) -> Member | None:
        return self.interaction.member

    @property
    def guild_id(self) -> int | None:
        return self.interaction.guild_id

    @property
    def message(self) -> Message | None:
        """The message the component is on."""
        return self.interaction.message

    @property
    def custom_id(self) -> str:
        data = self.interaction.data
        return data.custom_id or "" if data is not None else ""

    @property
    def values(self) -> list[str]:
        """Selected option values, or ids for user, role, mentionable and channel selects. Empty for buttons."""
        data = self.interaction.data
        return data.values if data is not None else []


type ItemCallback[S, B: BotLike] = Callable[[S, ComponentContext[B]], Awaitable[None]]


class ViewItem[S, B: BotLike]:
    """A button or select declared on a :class:`View` method."""

    __slots__: tuple[str, ...] = ("_pattern", "callback", "custom_id", "name", "prototype", "row")

    callback: ItemCallback[S, B]
    prototype: ItemComponent
    custom_id: str | None
    """The explicit id or template; None until the owning class assigns the default."""
    row: int | None
    name: str
    _pattern: re.Pattern[str] | None

    def __init__(
        self, callback: ItemCallback[S, B], prototype: ItemComponent, custom_id: str | None, row: int | None
    ) -> None:
        if row is not None and not 0 <= row < _MAX_ROWS:
            raise ValueError(f"row must be between 0 and {_MAX_ROWS - 1}, got {row}")
        self.callback = callback
        self.prototype = prototype
        self.custom_id = custom_id
        self.row = row
        self.name = getattr(callback, "__name__", "item")
        self._pattern = None

    @property
    def width(self) -> int:
        return 1 if isinstance(self.prototype, Button) else _ROW_WIDTH

    @property
    def template(self) -> str:
        assert self.custom_id is not None, "items get their id when the view class is created"
        return self.custom_id

    @property
    def placeholders(self) -> list[str]:
        return _PLACEHOLDER.findall(self.template)

    def match(self, custom_id: str) -> dict[str, str] | None:
        pattern = self._pattern
        if pattern is None:
            parts = _PLACEHOLDER.split(self.template)
            # split() alternates literal text and placeholder names.
            regex = "".join(re.escape(p) if i % 2 == 0 else f"(?P<{p}>.+?)" for i, p in enumerate(parts))
            pattern = self._pattern = re.compile(regex)
        found = pattern.fullmatch(custom_id)
        return found.groupdict() if found is not None else None

    def render(self, params: dict[str, str | int]) -> ItemComponent:
        missing = [p for p in self.placeholders if p not in params]
        if missing:
            raise LunaError(f"{self.name}: no value for {', '.join(missing)} in custom_id {self.template!r}")
        custom_id = _PLACEHOLDER.sub(lambda m: str(params[m.group(1)]), self.template)
        if len(custom_id) > _MAX_CUSTOM_ID:
            raise LunaError(f"{self.name}: custom_id {custom_id!r} is over {_MAX_CUSTOM_ID} characters")
        return msgspec.structs.replace(self.prototype, custom_id=custom_id)


def button[S, B: BotLike](
    label: str | None = None,
    *,
    style: ButtonStyle = ButtonStyle.SECONDARY,
    emoji: PartialEmoji | None = None,
    custom_id: str | None = None,
    disabled: bool = False,
    row: int | None = None,
) -> Callable[[ItemCallback[S, B]], ViewItem[S, B]]:
    """Marks a view method as a button. It needs a label, an emoji, or both."""
    if label is None and emoji is None:
        raise ValueError("a button needs a label or an emoji")
    prototype = Button(style=style, custom_id="", disabled=disabled)
    if label is not None:
        prototype.label = label
    if emoji is not None:
        prototype.emoji = emoji

    def decorator(fn: ItemCallback[S, B]) -> ViewItem[S, B]:
        return ViewItem(fn, prototype, custom_id, row)

    return decorator


def select[S, B: BotLike](
    kind: SelectKind = "string",
    *,
    options: Sequence[SelectOption] = (),
    placeholder: str | None = None,
    min_values: int = 1,
    max_values: int = 1,
    channel_types: Sequence[int] | None = None,
    disabled: bool = False,
    custom_id: str | None = None,
    row: int | None = None,
) -> Callable[[ItemCallback[S, B]], ViewItem[S, B]]:
    """Marks a view method as a select menu, which fills a row on its own.

    ``options`` are required for ``"string"`` selects and ignored for the others, which
    Discord fills with users, roles or channels. The choice is in :attr:`ComponentContext.values`.
    """
    prototype: ItemComponent
    match kind:
        case "string":
            if not options:
                raise ValueError("a string select needs options")
            prototype = StringSelect(custom_id="", options=list(options), min_values=min_values, max_values=max_values)
        case "user":
            prototype = UserSelect(custom_id="", min_values=min_values, max_values=max_values)
        case "role":
            prototype = RoleSelect(custom_id="", min_values=min_values, max_values=max_values)
        case "mentionable":
            prototype = MentionableSelect(custom_id="", min_values=min_values, max_values=max_values)
        case "channel":
            prototype = ChannelSelect(custom_id="", min_values=min_values, max_values=max_values)
            if channel_types is not None:
                prototype.channel_types = list(channel_types)
    prototype.disabled = disabled
    if placeholder is not None:
        prototype.placeholder = placeholder

    def decorator(fn: ItemCallback[S, B]) -> ViewItem[S, B]:
        return ViewItem(fn, prototype, custom_id, row)

    return decorator


class View[BotT: BotLike = BotLike]:
    """Subclass as ``View[MyBot]`` and declare items with :func:`button` and :func:`select`.

    Items are laid out in declaration order, five buttons or one select per row, unless
    ``row=`` pins them. A layout that cannot fit in five rows fails when the class is defined.
    """

    __view_items__: ClassVar[tuple[ViewItem[object, BotLike], ...]]
    __view_layout__: ClassVar[tuple[tuple[int, ...], ...]]
    """Indexes into ``__view_items__``, one tuple per row."""

    def __init_subclass__(cls) -> None:
        super().__init_subclass__()
        items: dict[str, ViewItem[object, BotLike]] = {}
        for klass in reversed(cls.__mro__):
            members: dict[str, object] = dict(vars(klass))
            for attr, value in members.items():
                if isinstance(value, ViewItem):
                    item = cast("ViewItem[object, BotLike]", value)
                    if item.custom_id is None:
                        item.custom_id = f"{klass.__name__}.{attr}"
                    items[attr] = item
        cls.__view_items__ = tuple(items.values())
        templates = [item.template for item in cls.__view_items__]
        duplicates = {t for t in templates if templates.count(t) > 1}
        if duplicates:
            raise ValueError(f"{cls.__qualname__}: custom_id used by more than one item: {', '.join(duplicates)}")
        cls.__view_layout__ = _layout(cls.__qualname__, cls.__view_items__)

    def rows(self, **params: str | int) -> list[ActionRow]:
        """The view's action rows, with ``params`` filling the ``custom_id`` placeholders."""
        items = self.__view_items__
        return [ActionRow(components=[items[i].render(params) for i in row]) for row in self.__view_layout__]

    def component(self, name: str, **params: str | int) -> ItemComponent:
        """One item by method name, for placing inside a Components v2 :class:`~luna.models.Section` or container."""
        for item in self.__view_items__:
            if item.name == name:
                return item.render(params)
        raise LunaError(f"{type(self).__qualname__} has no item named {name!r}")

    async def interaction_check(self, ctx: ComponentContext[BotT]) -> bool:
        """Runs before every callback. Return False to drop the click; respond here to tell the user why."""
        del ctx
        return True

    async def on_error(self, ctx: ComponentContext[BotT], item: ViewItem[object, BotT], error: Exception) -> None:
        """Called when a callback or :meth:`interaction_check` raises. Logs by default."""
        del ctx
        _log.error("view %s item %s raised", type(self).__qualname__, item.name, exc_info=error)


def _layout(owner: str, items: Sequence[ViewItem[object, BotLike]]) -> tuple[tuple[int, ...], ...]:
    rows: list[list[int]] = [[] for _ in range(_MAX_ROWS)]
    used = [0] * _MAX_ROWS

    def place(index: int, row: int) -> bool:
        if used[row] + items[index].width > _ROW_WIDTH:
            return False
        rows[row].append(index)
        used[row] += items[index].width
        return True

    for index, item in enumerate(items):
        if item.row is not None and not place(index, item.row):
            raise ValueError(f"{owner}: row {item.row} has no room for {item.name}")
    for index, item in enumerate(items):
        if item.row is None and not any(place(index, row) for row in range(_MAX_ROWS)):
            raise ValueError(f"{owner}: {item.name} does not fit in {_MAX_ROWS} rows")
    return tuple(tuple(row) for row in rows if row)


type _Entry[B: BotLike] = tuple[View[B], ViewItem[object, B]]
type _Scope = int | None
type _Match[B: BotLike] = tuple[View[B], ViewItem[object, B], dict[str, str]]


class ViewStore[B: BotLike]:
    """Routes component interactions to registered views. :class:`luna.Bot` keeps one."""

    __slots__: tuple[str, ...] = ("_exact", "_head_lengths", "_heads", "_order", "_templated")

    _exact: dict[tuple[str, _Scope], _Entry[B]]
    _templated: dict[tuple[str, _Scope], _Entry[B]]
    _heads: dict[tuple[str, _Scope], dict[str, int]]
    """Templates keyed by the literal text before their first placeholder, mapped to their
    registration order. A click only tries the templates its ``custom_id`` starts with."""
    _head_lengths: dict[int, int]
    """How many indexed templates have a head of each length."""
    _order: itertools.count[int]

    def __init__(self) -> None:
        self._exact = {}
        self._templated = {}
        self._heads = {}
        self._head_lengths = {}
        self._order = itertools.count()

    def __len__(self) -> int:
        return len(self._exact) + len(self._templated)

    def add(self, view: View[B], *, message_id: int | None = None) -> None:
        """Registers every item of ``view``. An item already registered by a class of the same
        module and name is replaced, so reloading an extension and adding the view again works."""
        entries = [(item.template, cast("ViewItem[object, B]", item)) for item in view.__view_items__]
        for template, _ in entries:
            current = self._table(template).get((template, message_id))
            if current is not None and _identity(current[0]) != _identity(view):
                raise LunaError(f"custom_id {template!r} is already handled by {_identity(current[0])}")
        for template, item in entries:
            table = self._table(template)
            if table is self._templated and (template, message_id) not in table:
                self._index(template, message_id)
            table[template, message_id] = (view, item)

    def remove(self, view: View[B], *, message_id: int | None = None) -> None:
        for item in view.__view_items__:
            table = self._table(item.template)
            current = table.get((item.template, message_id))
            if current is not None and current[0] is view:
                del table[item.template, message_id]
                if table is self._templated:
                    self._unindex(item.template, message_id)

    def find(self, custom_id: str, message_id: int | None) -> _Match[B] | None:
        """Views bound to the message win over views registered for every message."""
        scopes = (message_id, None) if message_id is not None else (None,)
        for scope in scopes:
            exact = self._exact.get((custom_id, scope))
            if exact is not None:
                return exact[0], exact[1], {}
            found = self._find_templated(custom_id, scope)
            if found is not None:
                return found
        return None

    def _find_templated(self, custom_id: str, scope: _Scope) -> _Match[B] | None:
        candidates: list[tuple[int, str]] = []
        for length in self._head_lengths:
            bucket = self._heads.get((custom_id[:length], scope))
            if bucket:
                candidates.extend((order, template) for template, order in bucket.items())
        # The template registered first wins when several match, as when they were scanned in order.
        candidates.sort()
        for _, template in candidates:
            view, item = self._templated[template, scope]
            if (params := item.match(custom_id)) is not None:
                return view, item, params
        return None

    def _index(self, template: str, scope: _Scope) -> None:
        head = _head(template)
        self._heads.setdefault((head, scope), {})[template] = next(self._order)
        self._head_lengths[len(head)] = self._head_lengths.get(len(head), 0) + 1

    def _unindex(self, template: str, scope: _Scope) -> None:
        head = _head(template)
        bucket = self._heads[head, scope]
        del bucket[template]
        if not bucket:
            del self._heads[head, scope]
        remaining = self._head_lengths[len(head)] - 1
        if remaining:
            self._head_lengths[len(head)] = remaining
        else:
            del self._head_lengths[len(head)]

    async def dispatch(self, bot: B, interaction: Interaction) -> bool:
        """Runs the matching callback. Returns False when no view handles the interaction."""
        data = interaction.data
        if interaction.type != Interaction.MESSAGE_COMPONENT or data is None or not data.custom_id:
            return False
        message_id = interaction.message.id if interaction.message is not None else None
        found = self.find(data.custom_id, message_id)
        if found is None:
            return False
        view, item, params = found
        ctx = ComponentContext(bot, interaction, params)
        try:
            if await view.interaction_check(ctx):
                await item.callback(view, ctx)
        except Exception as e:  # noqa: BLE001 - a failing callback goes to the view's handler, never the loop
            await view.on_error(ctx, item, e)
        return True

    def _table(self, template: str) -> dict[tuple[str, int | None], _Entry[B]]:
        return self._templated if _PLACEHOLDER.search(template) else self._exact


def _head(template: str) -> str:
    found = _PLACEHOLDER.search(template)
    return template[: found.start()] if found is not None else template


def _identity(view: View[BotLike] | object) -> str:
    cls = type(view)
    return f"{cls.__module__}.{cls.__qualname__}"
