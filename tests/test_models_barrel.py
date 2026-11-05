"""``luna.models`` re-exports its submodules, so the barrel's ``__all__`` must track theirs."""

from __future__ import annotations

import importlib
import pkgutil

import luna.models

# Not submodule names: msgspec's sentinel, re-exported so payloads can be built from luna.models alone.
EXTRA = frozenset({"UNSET", "UnsetType"})
# Exported by their submodule but deliberately not from the barrel: internal helpers, and
# Permissions, whose public home is the top-level ``luna`` package.
NOT_REEXPORTED = frozenset({"compose_edit", "snowflake_id", "Permissions"})


def _submodule_exports() -> set[str]:
    names: set[str] = set()
    for info in pkgutil.iter_modules(luna.models.__path__):
        if info.name.startswith("_"):
            continue
        module = importlib.import_module(f"luna.models.{info.name}")
        exported: tuple[str, ...] = getattr(module, "__all__", ())
        names.update(exported)
    return names


def test_barrel_all_matches_submodules() -> None:
    expected = (_submodule_exports() - NOT_REEXPORTED) | EXTRA
    assert set(luna.models.__all__) == expected


def test_barrel_names_resolve() -> None:
    missing = [name for name in luna.models.__all__ if not hasattr(luna.models, name)]
    assert missing == []
