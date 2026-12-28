"""The one place that reads runtime annotations. Everything it returns is typed ``object`` for the caller to narrow."""

from __future__ import annotations

import inspect
import types
import typing
from collections.abc import Callable
from dataclasses import dataclass
from typing import Literal

__all__ = ("RawParameter", "alias_value", "annotated_parts", "literal_values", "parameters", "union_members")

_MISSING = object()


@dataclass(frozen=True, slots=True)
class RawParameter:
    name: str
    kind: Literal["positional", "keyword_only", "var_positional"]
    annotation: object
    default: object

    @property
    def has_default(self) -> bool:
        return self.default is not _MISSING


def parameters(function: Callable[..., object]) -> list[RawParameter]:
    """Parameters of a plain function, with string annotations resolved."""
    if not isinstance(function, types.FunctionType):
        msg = f"commands must be plain async functions, got {type(function).__name__}"
        raise TypeError(msg)

    code = function.__code__
    hints: dict[str, object] = typing.get_type_hints(function, include_extras=True)
    named_count = code.co_argcount + code.co_kwonlyargcount
    positional = code.co_varnames[: code.co_argcount]
    keyword_only = code.co_varnames[code.co_argcount : named_count]

    defaults: tuple[object, ...] = function.__defaults__ or ()
    keyword_defaults: dict[str, object] = function.__kwdefaults__ or {}
    first_default = len(positional) - len(defaults)

    found: list[RawParameter] = []
    for index, name in enumerate(positional):
        default = defaults[index - first_default] if index >= first_default else _MISSING
        found.append(RawParameter(name, "positional", hints.get(name, str), default))

    if code.co_flags & inspect.CO_VARARGS:
        name = code.co_varnames[named_count]
        found.append(RawParameter(name, "var_positional", hints.get(name, str), ()))

    found.extend(
        RawParameter(name, "keyword_only", hints.get(name, str), keyword_defaults.get(name, _MISSING))
        for name in keyword_only
    )
    return found


def _origin(annotation: object) -> object:
    origin: object = typing.get_origin(annotation)
    return origin


def _args(annotation: object) -> tuple[object, ...]:
    args: tuple[object, ...] = typing.get_args(annotation)
    return args


def union_members(annotation: object) -> tuple[object, ...] | None:
    # `Annotated[T, ...] | None` builds a typing.Union rather than a types.UnionType.
    if isinstance(annotation, types.UnionType) or _origin(annotation) is typing.Union:  # pyright: ignore[reportDeprecated]
        return _args(annotation)
    return None


def alias_value(annotation: object) -> object | None:
    """What a ``type Name = ...`` alias stands for, or ``None`` when ``annotation`` is not one."""
    if isinstance(annotation, typing.TypeAliasType):
        value: object = annotation.__value__  # pyright: ignore[reportAny] - an alias's value is any annotation
        return value
    return None


def literal_values(annotation: object) -> tuple[object, ...] | None:
    return _args(annotation) if _origin(annotation) is Literal else None


def annotated_parts(annotation: object) -> tuple[object, tuple[object, ...]] | None:
    if _origin(annotation) is not typing.Annotated:
        return None

    args = _args(annotation)
    return args[0], args[1:]
