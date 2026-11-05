"""Conditions written as Python comparisons on model fields.

On the class (not an instance), ``Guild.xp`` is a column, so ``Guild.xp >= 100`` is a
condition, ``Guild.xp + 5`` is an atomic update, and conditions combine with ``&`` and ``|``.
Type checkers read these as plain ``bool`` and ``int`` expressions, which is why the helpers
below are typed the same way.
"""

from __future__ import annotations

from collections.abc import Iterable
from typing import cast, final, override

from luna.errors import QueryError

__all__ = (
    "Change",
    "Column",
    "Condition",
    "Descending",
    "Include",
    "RelationField",
    "contains",
    "desc",
    "ends_with",
    "equals",
    "is_in",
    "is_none",
    "not_",
    "related",
    "starts_with",
)


@final
class Condition:
    __slots__: tuple[str, ...] = ("models", "where")

    where: dict[str, object]
    models: frozenset[type]

    def __init__(self, where: dict[str, object], models: frozenset[type]) -> None:
        self.where = where
        self.models = models

    def __and__(self, other: Condition | bool) -> Condition:
        other = _condition(other)
        return Condition({"AND": [self.where, other.where]}, self.models | other.models)

    def __or__(self, other: Condition | bool) -> Condition:
        other = _condition(other)
        return Condition({"OR": [self.where, other.where]}, self.models | other.models)

    def __invert__(self) -> Condition:
        return Condition({"NOT": self.where}, self.models)

    def __bool__(self) -> bool:
        raise TypeError("a condition has no truth value: combine conditions with & and |, not `and` and `or`")

    @override
    def __repr__(self) -> str:
        return f"Condition({self.where!r})"


@final
class Change:
    """``Guild.xp + 5``: arithmetic the database applies, without reading the value first."""

    __slots__: tuple[str, ...] = ("column", "op", "operand")

    column: Column
    op: str
    operand: int | float

    def __init__(self, column: Column, op: str, operand: object) -> None:
        if isinstance(operand, bool) or not isinstance(operand, int | float):
            raise QueryError(f"{column!r} can only be changed by a number, got {operand!r}")
        self.column = column
        self.op = op
        self.operand = operand

    def encode(self, field: str) -> dict[str, object]:
        if field != self.column.name:
            raise QueryError(f"{field}= is set from {self.column!r}; arithmetic must use the same field")
        return {self.op: self.operand}


@final
class Descending:
    __slots__: tuple[str, ...] = ("column",)

    column: Column

    def __init__(self, column: Column) -> None:
        self.column = column


@final
class Column:
    """A model field accessed on the class."""

    __slots__: tuple[str, ...] = ("model", "name")

    model: type
    name: str

    def __init__(self, model: type, name: str) -> None:
        self.model = model
        self.name = name

    @override
    def __repr__(self) -> str:
        return f"{self.model.__name__}.{self.name}"

    @override
    def __hash__(self) -> int:
        return hash((self.model, self.name))

    def condition(self, where: object) -> Condition:
        return Condition({self.name: where}, frozenset({self.model}))

    def _compare(self, op: str, value: object) -> Condition:
        if isinstance(value, Column):
            raise QueryError(f"{self!r} cannot be compared with another field ({value!r}); compare it with a value")
        return self.condition({op: value})

    # These return conditions, not bools: the point of a column. Hence the ignores.
    @override
    def __eq__(self, value: object) -> Condition:  # pyright: ignore[reportIncompatibleMethodOverride]
        if isinstance(value, Column):
            raise QueryError(f"{self!r} cannot be compared with another field ({value!r}); compare it with a value")
        return self.condition(value)

    @override
    def __ne__(self, value: object) -> Condition:  # pyright: ignore[reportIncompatibleMethodOverride]
        return self._compare("not", value)

    def __lt__(self, value: object) -> Condition:
        return self._compare("lt", value)

    def __le__(self, value: object) -> Condition:
        return self._compare("lte", value)

    def __gt__(self, value: object) -> Condition:
        return self._compare("gt", value)

    def __ge__(self, value: object) -> Condition:
        return self._compare("gte", value)

    def startswith(self, prefix: str, *, ignore_case: bool = False) -> Condition:
        return self._text("starts_with", prefix, ignore_case=ignore_case)

    def endswith(self, suffix: str, *, ignore_case: bool = False) -> Condition:
        return self._text("ends_with", suffix, ignore_case=ignore_case)

    def _text(self, op: str, text: str, *, ignore_case: bool) -> Condition:
        return self.condition({op: text, "mode": "insensitive"} if ignore_case else {op: text})

    def __add__(self, operand: object) -> Change:
        return Change(self, "increment", operand)

    def __radd__(self, operand: object) -> Change:
        return Change(self, "increment", operand)

    def __sub__(self, operand: object) -> Change:
        return Change(self, "decrement", operand)

    def __mul__(self, operand: object) -> Change:
        return Change(self, "multiply", operand)

    def __rmul__(self, operand: object) -> Change:
        return Change(self, "multiply", operand)

    def __truediv__(self, operand: object) -> Change:
        return Change(self, "divide", operand)

    def __floordiv__(self, operand: object) -> Change:
        return Change(self, "divide", operand)


@final
class RelationField:
    """A relation accessed on the class, such as ``Member.warnings``. Pass it to ``include``."""

    __slots__: tuple[str, ...] = ("model", "name")

    model: type
    name: str

    def __init__(self, model: type, name: str) -> None:
        self.model = model
        self.name = name

    @override
    def __repr__(self) -> str:
        return f"{self.model.__name__}.{self.name}"


@final
class Include:
    """A relation to load, with its own filter, order and limit. Built by :func:`related`."""

    __slots__: tuple[str, ...] = ("conditions", "field", "include", "limit", "offset", "order_by")

    field: RelationField
    conditions: tuple[object, ...]
    order_by: tuple[object, ...]
    limit: int | None
    offset: int
    include: tuple[object, ...]

    def __init__(
        self,
        field: RelationField,
        *,
        conditions: tuple[object, ...],
        order_by: tuple[object, ...],
        limit: int | None,
        offset: int,
        include: tuple[object, ...],
    ) -> None:
        self.field = field
        self.conditions = conditions
        self.order_by = order_by
        self.limit = limit
        self.offset = offset
        self.include = include

    @override
    def __repr__(self) -> str:
        return f"related({self.field!r})"


def related(
    field: object,
    *conditions_: Condition | bool,
    order_by: object | tuple[object, ...] = (),
    limit: int | None = None,
    offset: int = 0,
    include: Iterable[object] = (),
) -> Include:
    """A relation to include, narrowed down. ``limit`` and ``offset`` count per record.

    ::

        related(Member.warnings, Warning.active == True, order_by=desc(Warning.id), limit=5)
    """
    if not isinstance(field, RelationField):
        raise QueryError(f"related() takes a relation such as Member.warnings, got {field!r}")
    order = cast("tuple[object, ...]", order_by) if isinstance(order_by, tuple) else (order_by,)
    return Include(field, conditions=conditions_, order_by=order, limit=limit, offset=offset, include=tuple(include))


def column(field: object) -> Column:
    if isinstance(field, Column):
        return field
    raise QueryError(f"expected a model field such as Guild.xp (on the class, not an instance), got {field!r}")


def _condition(value: object) -> Condition:
    if isinstance(value, Condition):
        return value
    raise QueryError(
        f"expected a condition such as Guild.xp >= 10, got {value!r}; compare fields on the class, not on an instance"
    )


def _as_bool(condition: Condition) -> bool:
    # Typed as bool so `where(Guild.xp >= 1, is_in(...))` reads the same to a type checker.
    return cast("bool", cast("object", condition))


def desc[T](field: T) -> T:
    """Sorts by ``field`` from largest to smallest: ``order_by(desc(Member.xp))``."""
    return cast("T", Descending(column(field)))


def is_in[T](field: T, values: Iterable[T]) -> bool:
    """``field`` equals one of ``values``."""
    return _as_bool(column(field).condition({"in": list(values)}))


def is_none(field: object) -> bool:
    """``field`` is ``None``. ``not_(is_none(...))`` asks for a value."""
    return _as_bool(column(field).condition(None))


def contains(field: str | None, text: str, *, ignore_case: bool = False) -> bool:
    where = {"contains": text, "mode": "insensitive"} if ignore_case else {"contains": text}
    return _as_bool(column(field).condition(where))


def starts_with(field: str | None, text: str, *, ignore_case: bool = False) -> bool:
    return _as_bool(column(field).startswith(text, ignore_case=ignore_case))


def ends_with(field: str | None, text: str, *, ignore_case: bool = False) -> bool:
    return _as_bool(column(field).endswith(text, ignore_case=ignore_case))


def equals(field: str | None, text: str, *, ignore_case: bool) -> bool:
    """Text equality; ``Guild.name == text`` already covers the case-sensitive form."""
    where: object = {"equals": text, "mode": "insensitive"} if ignore_case else text
    return _as_bool(column(field).condition(where))


def not_(condition: bool) -> bool:
    """Negates a condition. Like SQL, a ``None`` field matches neither a condition nor its negation."""
    return _as_bool(~_condition(condition))


def conditions(items: Iterable[object], model: type) -> list[dict[str, object]]:
    """Validates conditions for a query on ``model`` and returns their filters."""
    out: list[dict[str, object]] = []
    for item in items:
        cond = _condition(item)
        if stray := next((m for m in cond.models if not issubclass(model, m)), None):
            raise QueryError(f"a {model.__name__} query got a condition on {stray.__name__}")
        out.append(cond.where)
    return out
