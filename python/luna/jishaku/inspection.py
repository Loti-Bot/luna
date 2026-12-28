from __future__ import annotations

import inspect
from collections.abc import Sized
from typing import cast

__all__ = ("describe",)

_REPR_LIMIT = 500


def _safe(describer: object) -> str | None:
    """Calls a zero-argument describer, swallowing what objects with broken dunders raise."""
    if not callable(describer):
        return None

    try:
        description = describer()
    except Exception:  # noqa: BLE001 - one failing detail should not hide the rest
        return None
    return description if isinstance(description, str) else None


def describe(obj: object) -> str:
    """What ``jsk pyi`` shows for a result: type, origin, signature, size and MRO."""
    cls = obj if isinstance(obj, type) else type(obj)
    lines = [f"type      {type(obj).__module__}.{type(obj).__qualname__}", f"id        {id(obj):#x}"]

    rendered = _safe(lambda: repr(obj)) or "<repr failed>"
    if len(rendered) > _REPR_LIMIT:
        rendered = rendered[: _REPR_LIMIT - 3] + "..."
    lines.append(f"repr      {rendered}")

    module = inspect.getmodule(obj)
    if module is not None:
        lines.append(f"module    {module.__name__}")

    origin = cast("type", obj if inspect.isroutine(obj) or isinstance(obj, type) else cls)
    source = _safe(lambda: inspect.getsourcefile(origin))
    if source is not None:
        line = _safe(lambda: str(inspect.getsourcelines(origin)[1]))
        lines.append(f"file      {source}:{line}" if line is not None else f"file      {source}")

    if callable(obj):
        signature = _safe(lambda: str(inspect.signature(obj)))
        if signature is not None:
            lines.append(f"signature {signature}")

    if isinstance(obj, Sized):
        size = _safe(lambda: str(len(obj)))
        if size is not None:
            lines.append(f"length    {size}")

    if isinstance(obj, type):
        lines.append(f"mro       {' -> '.join(base.__qualname__ for base in obj.__mro__)}")

    doc = inspect.getdoc(obj)
    if doc:
        lines.append(f"doc       {doc.splitlines()[0]}")

    return "\n".join(lines)
