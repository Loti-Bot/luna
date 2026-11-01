"""The one place that reads runtime annotations.

Command parameters are declared with ordinary annotations, so building a command means
inspecting objects whose static type is unknowable. Everything that leaves this module is
typed as ``object`` and narrowed by the caller.
"""

from __future__ import annotations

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


def parameters(fn: Callable[..., object]) -> list[RawParameter]:
    """Parameters of a plain function, with string annotations resolved."""
    if not isinstance(fn, types.FunctionType):
        msg = f"commands must be plain async functions, got {type(fn).__name__}"
        raise TypeError(msg)
    code = fn.__code__
    hints: dict[str, object] = typing.get_type_hints(fn, include_extras=True)
    positional = code.co_varnames[: code.co_argcount]
    keyword_only = code.co_varnames[code.co_argcount : code.co_argcount + code.co_kwonlyargcount]
    defaults: tuple[object, ...] = fn.__defaults__ or ()
    kwdefaults: dict[str, object] = fn.__kwdefaults__ or {}
    first_default = len(positional) - len(defaults)

    out: list[RawParameter] = []
    for i, name in enumerate(positional):
        default = defaults[i - first_default] if i >= first_default else _MISSING
        out.append(RawParameter(name, "positional", hints.get(name, str), default))
    if code.co_flags & 0x04:  # CO_VARARGS
        name = code.co_varnames[code.co_argcount + code.co_kwonlyargcount]
        out.append(RawParameter(name, "var_positional", hints.get(name, str), ()))
    out.extend(
        RawParameter(name, "keyword_only", hints.get(name, str), kwdefaults.get(name, _MISSING))
        for name in keyword_only
    )
    return out


def _origin(tp: object) -> object:
    origin: object = typing.get_origin(tp)
    return origin


def _args(tp: object) -> tuple[object, ...]:
    args: tuple[object, ...] = typing.get_args(tp)
    return args


def union_members(tp: object) -> tuple[object, ...] | None:
    # `Annotated[T, ...] | None` builds a typing.Union rather than a types.UnionType.
    if isinstance(tp, types.UnionType) or _origin(tp) is typing.Union:  # pyright: ignore[reportDeprecated]
        return _args(tp)
    return None


def alias_value(tp: object) -> object | None:
    """What a ``type Name = ...`` alias stands for, or ``None`` when ``tp`` is not one."""
    if isinstance(tp, typing.TypeAliasType):
        value: object = tp.__value__  # pyright: ignore[reportAny] - an alias's value is any annotation
        return value
    return None


def literal_values(tp: object) -> tuple[object, ...] | None:
    return _args(tp) if _origin(tp) is Literal else None


def annotated_parts(tp: object) -> tuple[object, tuple[object, ...]] | None:
    if _origin(tp) is typing.Annotated:
        args = _args(tp)
        return args[0], args[1:]
    return None
