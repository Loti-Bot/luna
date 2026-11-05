"""File signatures for extension modules, compared between polls to spot edits."""

from __future__ import annotations

import contextlib
import importlib.util
from pathlib import Path
from types import ModuleType

__all__ = ("Signature", "drop_bytecode", "signature", "source_paths")

type Signature = tuple[tuple[str, int, int], ...]


def source_paths(module: ModuleType) -> list[Path]:
    """The files whose edits should reload ``module``.

    A package extension is watched as a whole, since its submodules are re-imported with it.
    """
    file = module.__file__
    if file is None:
        return []
    path = Path(file)
    if path.name == "__init__.py":
        return sorted(path.parent.rglob("*.py"))
    return [path]


def signature(paths: list[Path]) -> Signature:
    """Nanosecond mtimes and sizes, so two saves within the same second still differ.

    A file that disappears mid-poll is left out rather than raised on; the next poll sees
    the editor's finished write.
    """
    entries: list[tuple[str, int, int]] = []
    for path in paths:
        try:
            st = path.stat()
        except OSError:
            continue
        entries.append((str(path), st.st_mtime_ns, st.st_size))
    return tuple(entries)


def drop_bytecode(paths: list[Path]) -> None:
    """Deletes cached bytecode for ``paths``.

    The import system trusts a ``.pyc`` whose recorded mtime (whole seconds) and size match the
    source, so an edit that keeps the size within the same second would load the old code.
    """
    for path in paths:
        with contextlib.suppress(OSError, ValueError, NotImplementedError):
            Path(importlib.util.cache_from_source(str(path))).unlink(missing_ok=True)
