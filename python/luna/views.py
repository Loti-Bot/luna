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

:func:`menu_item` entries that share a ``menu`` name render as one overflow menu, which takes
a button's place in a row. Such a message needs Components v2, so it can carry no ``content``.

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
    MenuActionItem,
    OverflowMenu,
    OverflowMenuGroup,
    RoleSelect,
    SelectOption,
    StringSelect,
    UserSelect,
)
from luna.models.expressions import PartialEmoji

__all__ = (
    "ButtonStyle",
    "ComponentContext",
    "MenuItemStyle",
    "View",
    "ViewItem",
    "ViewStore",
    "button",
    "menu_item",
    "select",
)

_log = logging.getLogger("luna.views")

_MAX_ROWS = 5
_ROW_WIDTH = 5
_MAX_CUSTOM_ID = 100
_PLACEHOLDER = re.compile(r"\{([A-Za-z_][A-Za-z0-9_]*)\}")

type SelectKind = Literal["string", "user", "role", "mentionable", "channel"]
type ItemComponent = (
    Button | StringSelect | UserSelect | RoleSelect | MentionableSelect | ChannelSelect | MenuActionItem
)
type ViewComponent = Button | StringSelect | UserSelect | RoleSelect | MentionableSelect | ChannelSelect | OverflowMenu


class ButtonStyle(IntEnum):
    """Styles a view button can take. Link and premium buttons have no ``custom_id`` to route."""

    PRIMARY = 1
    SECONDARY = 2
    SUCCESS = 3
    DANGER = 4


class MenuItemStyle(IntEnum):
    """Styles a view menu item can take. Link items have no ``custom_id`` to route."""

    DEFAULT = 1
    DANGER = 2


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
    """A button, select or menu item declared on a :class:`View` method."""

    __slots__: tuple[str, ...] = ("_pattern", "callback", "custom_id", "group", "menu", "name", "prototype", "row")

    callback: ItemCallback[S, B]
    prototype: ItemComponent
    custom_id: str | None
    """The explicit id or template; None until the owning class assigns the default."""
    row: int | None
    name: str
    menu: str | None
    """The overflow menu this item belongs to, for :func:`menu_item` entries."""
    group: str | None
    """The labelled group of :attr:`menu` the item sits in; None for the unlabelled group."""
    _pattern: re.Pattern[str] | None

    def __init__(
        self,
        callback: ItemCallback[S, B],
        prototype: ItemComponent,
        custom_id: str | None,
        row: int | None,
        *,
        menu: str | None = None,
        group: str | None = None,
    ) -> None:
        if row is not None and not 0 <= row < _MAX_ROWS:
            raise ValueError(f"row must be between 0 and {_MAX_ROWS - 1}, got {row}")
        self.callback = callback
        self.prototype = prototype
        self.custom_id = custom_id
        self.row = row
        self.name = getattr(callback, "__name__", "item")
        self.menu = menu
        self.group = group
        self._pattern = None

    @property
    def width(self) -> int:
        return 1 if isinstance(self.prototype, Button | MenuActionItem) else _ROW_WIDTH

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


def menu_item[S, B: BotLike](
    label: str,
    *,
    menu: str,
    group: str | None = None,
    style: MenuItemStyle = MenuItemStyle.DEFAULT,
    description: str | None = None,
    emoji: PartialEmoji | None = None,
    custom_id: str | None = None,
    disabled: bool = False,
    row: int | None = None,
) -> Callable[[ItemCallback[S, B]], ViewItem[S, B]]:
    """Marks a view method as an entry of the overflow menu named ``menu``.

    Entries sharing a ``menu`` render as one :class:`~luna.models.OverflowMenu` that takes a
    button's place in a row, with ``group`` labels in order of first use and entries in
    declaration order. ``row`` on any entry pins the whole menu.
    """
    prototype = MenuActionItem(label=label, style=style, custom_id="", disabled=disabled)
    if description is not None:
        prototype.description = description
    if emoji is not None:
        prototype.emoji = emoji

    def decorator(fn: ItemCallback[S, B]) -> ViewItem[S, B]:
        return ViewItem(fn, prototype, custom_id, row, menu=menu, group=group)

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
    """Subclass as ``View[MyBot]`` and declare items with :func:`button`, :func:`select` and
    :func:`menu_item`.

    Items are laid out in declaration order, five buttons or overflow menus, or one select, per
    row, unless ``row=`` pins them. A layout that cannot fit in five rows fails when the class
    is defined.
    """

    __view_items__: ClassVar[tuple[ViewItem[object, BotLike], ...]]
    __view_layout__: ClassVar[tuple[tuple[tuple[int, ...], ...], ...]]
    """One tuple per row of components, each a tuple of indexes into ``__view_items__``: one
    index for a button or select, every entry of an overflow menu for a menu."""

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
        menus = {item.menu for item in cls.__view_items__ if item.menu is not None}
        clashes = menus & {item.name for item in cls.__view_items__}
        if clashes:
            raise ValueError(f"{cls.__qualname__}: menu named like an item: {', '.join(sorted(clashes))}")
        cls.__view_layout__ = _layout(cls.__qualname__, cls.__view_items__)

    def rows(self, **params: str | int) -> list[ActionRow]:
        """The view's action rows, with ``params`` filling the ``custom_id`` placeholders."""
        return [ActionRow(components=[self._render(slot, params) for slot in row]) for row in self.__view_layout__]

    def component(self, name: str, **params: str | int) -> ViewComponent:
        """One button or select by method name, or a whole overflow menu by its ``menu`` name,
        for placing inside a Components v2 :class:`~luna.models.Section` or container."""
        for row in self.__view_layout__:
            for slot in row:
                item = self.__view_items__[slot[0]]
                if (item.menu or item.name) == name:
                    return self._render(slot, params)
        for item in self.__view_items__:
            if item.name == name:
                raise LunaError(f"{item.name} is an entry of the menu {item.menu!r}; render the menu instead")
        raise LunaError(f"{type(self).__qualname__} has no item named {name!r}")

    def _render(self, slot: tuple[int, ...], params: dict[str, str | int]) -> ViewComponent:
        items = [self.__view_items__[i] for i in slot]
        if items[0].menu is None:
            rendered = items[0].render(params)
            assert not isinstance(rendered, MenuActionItem), "menu entries always carry their menu name"
            return rendered
        groups: dict[str | None, list[MenuActionItem]] = {}
        for item in items:
            entry = item.render(params)
            assert isinstance(entry, MenuActionItem), "only menu_item entries carry a menu name"
            groups.setdefault(item.group, []).append(entry)
        return OverflowMenu(
            groups=[
                OverflowMenuGroup(components=entries)
                if label is None
                else OverflowMenuGroup(components=entries, label=label)
                for label, entries in groups.items()
            ]
        )

    async def interaction_check(self, ctx: ComponentContext[BotT]) -> bool:
        """Runs before every callback. Return False to drop the click; respond here to tell the user why."""
        del ctx
        return True

    async def on_error(self, ctx: ComponentContext[BotT], item: ViewItem[object, BotT], error: Exception) -> None:
        """Called when a callback or :meth:`interaction_check` raises. Logs by default."""
        del ctx
        _log.error("view %s item %s raised", type(self).__qualname__, item.name, exc_info=error)


def _slots(owner: str, items: Sequence[ViewItem[object, BotLike]]) -> list[tuple[tuple[int, ...], int | None]]:
    """Groups items into the components they render as, each with the row it is pinned to."""
    slots: list[list[int]] = []
    menus: dict[str, list[int]] = {}
    for index, item in enumerate(items):
        if item.menu is None:
            slots.append([index])
        elif item.menu in menus:
            menus[item.menu].append(index)
        else:
            slots.append(menus.setdefault(item.menu, [index]))
    placed: list[tuple[tuple[int, ...], int | None]] = []
    for slot in slots:
        pins = {row for i in slot if (row := items[i].row) is not None}
        if len(pins) > 1:
            raise ValueError(f"{owner}: menu {items[slot[0]].menu!r} is pinned to rows {sorted(pins)}")
        placed.append((tuple(slot), pins.pop() if pins else None))
    return placed


def _layout(owner: str, items: Sequence[ViewItem[object, BotLike]]) -> tuple[tuple[tuple[int, ...], ...], ...]:
    rows: list[list[tuple[int, ...]]] = [[] for _ in range(_MAX_ROWS)]
    used = [0] * _MAX_ROWS

    def name(slot: tuple[int, ...]) -> str:
        item = items[slot[0]]
        return item.menu or item.name

    def place(slot: tuple[int, ...], row: int) -> bool:
        width = items[slot[0]].width
        if used[row] + width > _ROW_WIDTH:
            return False
        rows[row].append(slot)
        used[row] += width
        return True

    slots = _slots(owner, items)
    for slot, pin in slots:
        if pin is not None and not place(slot, pin):
            raise ValueError(f"{owner}: row {pin} has no room for {name(slot)}")
    for slot, pin in slots:
        if pin is None and not any(place(slot, row) for row in range(_MAX_ROWS)):
            raise ValueError(f"{owner}: {name(slot)} does not fit in {_MAX_ROWS} rows")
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
