"""``luna new``: writes a minimal bot project from the templates shipped in ``luna/cli/templates``."""

from __future__ import annotations

import re
from importlib.resources import files
from pathlib import Path
from string import Template

import luna

__all__ = ("TEMPLATES", "ScaffoldError", "project_name", "scaffold")

# Template file -> path in the new project. Dotfiles are stored without the dot so packaging
# tools that skip hidden files still ship them.
TEMPLATES: dict[str, str] = {
    "pyproject.toml.tmpl": "pyproject.toml",
    "bot.py.tmpl": "bot.py",
    "env.example.tmpl": ".env.example",
    "gitignore.tmpl": ".gitignore",
}


class ScaffoldError(RuntimeError):
    pass


def project_name(directory: Path) -> str:
    """A PEP 508 name from the directory name: ``My Bot`` becomes ``my-bot``."""
    name = re.sub(r"[^a-z0-9]+", "-", directory.resolve().name.lower()).strip("-")
    if not name or not name[0].isalpha():
        raise ScaffoldError(f"cannot derive a project name from {directory.name!r}; pass --name")
    return name


def _class_name(name: str) -> str:
    base = "".join(part.capitalize() for part in name.split("-"))
    # "my-bot" becomes MyBot, not MyBotBot.
    return base if base.endswith("Bot") else f"{base}Bot"


def _sources(luna_path: Path | None) -> str:
    if luna_path is None:
        return ""
    # TOML strings take forward slashes on every platform; backslashes would be escapes.
    return f'\n[tool.uv.sources]\nluna = {{ path = "{luna_path.resolve().as_posix()}", editable = true }}\n'


def scaffold(directory: Path, *, name: str | None = None, luna_path: Path | None = None) -> list[Path]:
    """Creates the project and returns the files written. Refuses to touch a non-empty directory."""
    if directory.exists() and (not directory.is_dir() or any(directory.iterdir())):
        raise ScaffoldError(f"{directory} already exists and is not empty")
    name = name or project_name(directory)
    if not re.fullmatch(r"[a-z][a-z0-9-]*", name):
        raise ScaffoldError(f"{name!r} is not a valid project name (lowercase letters, digits, dashes)")
    values = {
        "name": name,
        "class_name": _class_name(name),
        "luna_version": luna.__version__,
        "sources": _sources(luna_path),
    }
    templates = files("luna.cli") / "templates"
    directory.mkdir(parents=True, exist_ok=True)
    written: list[Path] = []
    for source, target in TEMPLATES.items():
        text = Template((templates / source).read_text(encoding="utf-8")).substitute(values)
        path = directory / target
        _ = path.write_text(text, encoding="utf-8", newline="\n")
        written.append(path)
    return written
