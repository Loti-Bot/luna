"""Snapshot of Luna's public API, so an accidental break shows up as a diff in review.

Every public module (no underscore anywhere in its dotted path) must define ``__all__``. The
names it exports, and the signatures of the callables defined there, are rendered into
tests/snapshots/public_api.txt. To accept an intended change, regenerate the file with
``LUNA_UPDATE_SNAPSHOTS=1 uv run pytest tests/test_public_api.py`` and commit the diff.
"""

from __future__ import annotations

import importlib
import inspect
import os
import pkgutil
import re
import types
from pathlib import Path
from typing import cast

import luna

SNAPSHOT = Path(__file__).parent / "snapshots" / "public_api.txt"
UPDATE_ENV = "LUNA_UPDATE_SNAPSHOTS"

# Object reprs in defaults (sentinels, factories) carry addresses that change every run.
_ADDRESS = re.compile(r" at 0x[0-9a-fA-F]+")


def _is_public(module_name: str) -> bool:
    # Private modules and __main__ entry points are excluded by the same underscore rule.
    return not any(part.startswith("_") for part in module_name.split("."))


def _public_modules() -> list[types.ModuleType]:
    modules = [luna]
    for info in pkgutil.walk_packages(luna.__path__, prefix="luna."):
        if not _is_public(info.name):
            continue
        modules.append(importlib.import_module(info.name))
    return sorted(modules, key=lambda m: m.__name__)


def _exports(module: types.ModuleType) -> tuple[str, ...] | None:
    names: object = getattr(module, "__all__", None)
    if not isinstance(names, (tuple, list)):
        return None
    return tuple(str(name) for name in names)  # pyright: ignore[reportUnknownVariableType, reportUnknownArgumentType]


def _signature(obj: object) -> str:
    try:
        text = str(inspect.signature(obj))  # pyright: ignore[reportArgumentType]
    except (TypeError, ValueError):
        return "(...)"
    return _ADDRESS.sub("", text)


def _owner(cls: type, name: str) -> type | None:
    for base in cls.__mro__:
        if name in vars(base):
            return base
    return None


def _class_lines(cls: type) -> list[str]:
    lines = [f"  class {cls.__name__}{_signature(cls)}"]
    for name in sorted(dir(cls)):
        if name.startswith("_"):
            continue
        owner = _owner(cls, name)
        # Members inherited from the standard library or msgspec are not Luna's API to break.
        if owner is None or not owner.__module__.startswith("luna"):
            continue
        raw = cast("object", inspect.getattr_static(cls, name))
        if isinstance(raw, (property, types.GetSetDescriptorType)):
            lines.append(f"    {name}: property")
        elif isinstance(raw, types.MemberDescriptorType):
            lines.append(f"    {name}: field")
        elif isinstance(raw, (staticmethod, classmethod)) or callable(raw):
            # getattr unwraps static and class methods, so their signatures drop cls.
            bound = cast("object", getattr(cls, name))
            lines.append(f"    {name}{_signature(bound)}")
        else:
            lines.append(f"    {name}: {type(raw).__name__}")
    return lines


def _module_lines(module: types.ModuleType, exports: tuple[str, ...]) -> list[str]:
    lines = [module.__name__]
    for name in sorted(exports):
        value: object = getattr(module, name, None)
        origin: object = getattr(value, "__module__", None)
        if isinstance(value, types.ModuleType):
            lines.append(f"  {name} = module {value.__name__}")
        elif isinstance(origin, str) and origin != module.__name__ and _is_public(origin):
            # Re-exports point at the defining module, which records the details once. Objects
            # from private modules are expanded here instead, since those modules are not listed.
            lines.append(f"  {name} = {origin}.{name}")
        elif isinstance(value, type):
            lines.extend(_class_lines(value))
        elif callable(value):
            lines.append(f"  def {name}{_signature(value)}")
        else:
            lines.append(f"  {name}: {type(value).__name__}")
    return lines


def render() -> str:
    blocks: list[str] = []
    for module in _public_modules():
        exports = _exports(module)
        if exports is not None:
            blocks.append("\n".join(_module_lines(module, exports)))
    return "\n\n".join(blocks) + "\n"


def test_every_public_module_defines_all() -> None:
    missing = [m.__name__ for m in _public_modules() if _exports(m) is None]
    assert missing == []


def test_every_exported_name_exists() -> None:
    broken = [f"{m.__name__}.{name}" for m in _public_modules() for name in _exports(m) or () if not hasattr(m, name)]
    assert broken == []


def test_public_api_matches_snapshot() -> None:
    current = render()
    if os.environ.get(UPDATE_ENV) == "1":
        SNAPSHOT.parent.mkdir(exist_ok=True)
        _ = SNAPSHOT.write_text(current, encoding="utf-8", newline="\n")
        return
    expected = SNAPSHOT.read_text(encoding="utf-8") if SNAPSHOT.exists() else ""
    assert current == expected, (
        f"The public API changed. If that is intended, run `{UPDATE_ENV}=1 uv run pytest tests/test_public_api.py` "
        f"and commit {SNAPSHOT.relative_to(Path.cwd()) if SNAPSHOT.is_relative_to(Path.cwd()) else SNAPSHOT}."
    )
