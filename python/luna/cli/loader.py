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


def _import_file(target: str) -> ModuleType:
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


def _import(target: str) -> ModuleType:
    if target.endswith(".py") or "/" in target or "\\" in target:
        return _import_file(target)

    # A console script does not put the current directory on sys.path.
    cwd = str(Path.cwd())
    if cwd not in sys.path:
        sys.path.insert(0, cwd)

    try:
        return importlib.import_module(target)
    except ModuleNotFoundError as error:
        if error.name == target:
            raise BotLoadError(f"no module named {target!r} (run from the project directory?)") from error
        raise


async def load_bot(spec: str) -> Bot:
    """Imports ``module[:attribute]`` and returns the bot it names.

    The attribute is a :class:`Bot` or a zero-argument factory (sync or async) returning one.
    ``path/to/bot.py:create_bot`` works too.
    """
    target, _, attribute = spec.rpartition(":")
    # Only an identifier counts as the attribute, so a bare "C:\\bots\\bot.py" stays a path.
    if not target or not attribute.isidentifier():
        target, attribute = spec, ""
    module = _import(target)
    names = (attribute,) if attribute else _DEFAULT_ATTRS

    for name in names:
        candidate = cast("object", getattr(module, name, None))
        if candidate is None:
            continue
        if isinstance(candidate, Bot):
            return candidate
        if not callable(candidate):
            raise BotLoadError(f"{target}:{name} is {type(candidate).__name__}, not a Bot or a factory")

        # Typed as object: the factory is the user's code and may return anything.
        bot = cast("object", cast("_Factory", candidate)())
        if inspect.isawaitable(bot):
            bot = cast("object", await bot)
        if not isinstance(bot, Bot):
            raise BotLoadError(f"{target}:{name}() returned {type(bot).__name__}, not a Bot")
        return bot

    raise BotLoadError(f"{target} has no {' or '.join(names)}; pass MODULE:ATTRIBUTE")
