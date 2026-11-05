# Sphinx loads this file by path; it is not part of a package.
# ruff: noqa: INP001
from __future__ import annotations

import inspect
import sys
import types
from collections.abc import Callable
from pathlib import Path
from typing import Protocol

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "python"))


def _native_from_stub() -> None:
    """Stand in for the compiled ``luna._native`` with its type stub.

    Read the Docs does not build the Rust extension (a full cargo build would not fit its build
    time limit), and autodoc only needs the names to exist. The stub is valid Python, so
    executing it gives classes and functions with the documented signatures; names that are only
    annotated get a placeholder. The stub is used even when a local build exists, so a local
    docs build matches the one on Read the Docs.
    """
    stub = ROOT / "python" / "luna" / "_native.pyi"
    module = types.ModuleType("luna._native")
    module.__file__ = str(stub)
    exec(compile(stub.read_text(encoding="utf-8"), str(stub), "exec"), module.__dict__)  # noqa: S102 - our own stub
    annotations = inspect.get_annotations(module)
    for name in annotations:
        if not hasattr(module, name):
            setattr(module, name, "stub")
    sys.modules["luna._native"] = module


_native_from_stub()

project = "Luna"
copyright = "Loti-Bot"  # noqa: A001 - Sphinx reads this name
author = "Loti-Bot"

extensions = ["myst_parser", "sphinx.ext.autodoc", "sphinx.ext.napoleon", "sphinx.ext.viewcode"]
source_suffix = {".md": "markdown", ".rst": "restructuredtext"}
root_doc = "index"
exclude_patterns = ["_build", "_discord-api-docs/**", "snippets/**"]

myst_heading_anchors = 3

# Members come from each package's __all__, so the reference shows what users import rather
# than where it happens to be defined.
autodoc_default_options = {"members": True, "undoc-members": True, "show-inheritance": True}
autodoc_member_order = "bysource"
autodoc_typehints = "signature"
autodoc_class_signature = "separated"


def _drop_generated_docstring(
    _app: object, what: str, _name: str, obj: object, _options: object, lines: list[str]
) -> None:
    # A dataclass without a docstring gets "Name(field: type = default, ...)" as one, which
    # repeats the signature autodoc already shows and is not valid reStructuredText.
    if what == "class" and isinstance(obj, type) and lines and lines[0].startswith(f"{obj.__name__}("):
        lines.clear()


class _Sphinx(Protocol):
    # The one method used below; sphinx is installed for docs builds only, not in the dev environment.
    def connect(self, event: str, callback: Callable[..., None]) -> int: ...


def setup(app: _Sphinx) -> None:
    _ = app.connect("autodoc-process-docstring", _drop_generated_docstring)


html_theme = "sphinx_rtd_theme"
html_static_path = ["_discord-api-docs"]
