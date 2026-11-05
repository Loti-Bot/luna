"""Finds the user's bot from a ``module:attribute`` spec, the way ``uvicorn app:app`` does."""

from __future__ import annotations

import importlib
import importlib.util
import inspect
import sys
from collections.abc import Awaitable, Callable
from pathlib import Path
from types import ModuleType
from typing import cast

from luna.runtime.bot import Bot

__all__ = ("DEFAULT_SPEC", "BotLoadError", "load_bot")

DEFAULT_SPEC = "bot:create_bot"
# Tried in order when the spec names only a module.
_DEFAULT_ATTRS = ("create_bot", "bot")

type _Factory = Callable[[], Bot | Awaitable[Bot]]


class BotLoadError(RuntimeError):
    pass


def _import(target: str) -> ModuleType:
    if target.endswith(".py") or "/" in target or "\\" in target:
        path = Path(target).resolve()
        if not path.is_file():
            raise BotLoadError(f"no such file: {target}")
        spec = importlib.util.spec_from_file_location(path.stem, path)
        if spec is None or spec.loader is None:
            raise BotLoadError(f"cannot import {target}")
        module = importlib.util.module_from_spec(spec)
        # Registered first so dataclasses and pickling inside the module can find it by name.
        sys.modules[path.stem] = module
        spec.loader.exec_module(module)
        return module
    # Run from a project directory, the bot module sits next to the caller, not on sys.path.
    cwd = str(Path.cwd())
    if cwd not in sys.path:
        sys.path.insert(0, cwd)
    try:
        return importlib.import_module(target)
    except ModuleNotFoundError as e:
        if e.name == target:
            raise BotLoadError(f"no module named {target!r} (run from the project directory?)") from e
        raise


async def load_bot(spec: str) -> Bot:
    """Imports ``module[:attribute]`` and returns the bot it names.

    The attribute is a :class:`Bot` or a zero-argument factory (sync or async) returning one.
    ``path/to/bot.py:create_bot`` works too.
    """
    head, sep, tail = spec.rpartition(":")
    # Only an identifier counts as the attribute, so a bare "C:\\bots\\bot.py" stays a path.
    target, attr = (head, tail) if sep and head and tail.isidentifier() else (spec, "")
    module = _import(target)
    names = (attr,) if attr else _DEFAULT_ATTRS
    for name in names:
        value = cast("object", getattr(module, name, None))
        if value is None:
            continue
        if isinstance(value, Bot):
            return value
        if callable(value):
            # Typed as object: the factory is the user's code and may return anything.
            result = cast("object", cast("_Factory", value)())
            if inspect.isawaitable(result):
                result = cast("object", await result)
            if isinstance(result, Bot):
                return result
            raise BotLoadError(f"{target}:{name}() returned {type(result).__name__}, not a Bot")
        raise BotLoadError(f"{target}:{name} is {type(value).__name__}, not a Bot or a factory")
    raise BotLoadError(f"{target} has no {' or '.join(names)}; pass MODULE:ATTRIBUTE")
