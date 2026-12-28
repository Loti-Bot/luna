from __future__ import annotations

import os
from collections.abc import Mapping
from dataclasses import dataclass, field
from enum import Enum

__all__ = ("Feature", "JishakuConfig")

_TRUE = frozenset({"1", "true", "yes", "on"})


class Feature(Enum):
    """Groups of ``jsk`` subcommands that can be switched off, at startup or with ``jsk disable``."""

    PYTHON = "python"
    """``py``, ``pyi``, ``dis``, ``ast`` and ``retain``."""
    SHELL = "shell"
    """``sh``, ``git`` and ``pip``."""
    EXTENSIONS = "extensions"
    """``load``, ``unload``, ``reload``, ``sync`` and ``shutdown``."""
    INVOCATION = "invocation"
    """``exec``, ``sudo``, ``rerun``, ``repeat`` and ``debug``."""
    FILESYSTEM = "filesystem"
    """``cat`` and ``source``."""
    NETWORK = "network"
    """``curl`` and ``rtt``."""
    GUILD = "guild"
    """``permtrace``."""


@dataclass(slots=True)
class JishakuConfig:
    """Settings for the ``jsk`` cog. Pass to ``Bot(jishaku=...)`` or :meth:`luna.Bot.enable_jishaku`."""

    name: str = "jsk"
    aliases: tuple[str, ...] = ("jishaku",)
    disabled: frozenset[Feature] = field(default_factory=frozenset[Feature])
    retain: bool = False
    """Keep variables between ``jsk py`` runs. Toggle at runtime with ``jsk retain``."""
    underscore: bool = True
    """Prefix the names injected into ``jsk py`` with ``_`` (``_ctx``, ``_bot``), so they don't shadow yours."""
    shell_timeout: float = 120.0
    max_fetch_bytes: int = 1 << 20
    """Cap on what ``jsk curl`` downloads and ``jsk cat`` reads."""

    @classmethod
    def from_env(cls, environ: Mapping[str, str] | None = None) -> JishakuConfig:
        """Reads ``LUNA_JISHAKU_DISABLE`` (comma-separated feature names), ``LUNA_JISHAKU_RETAIN``,
        ``LUNA_JISHAKU_NO_UNDERSCORE`` and ``LUNA_JISHAKU_SHELL_TIMEOUT``."""
        env = os.environ if environ is None else environ
        names = {name.strip().lower() for name in env.get("LUNA_JISHAKU_DISABLE", "").split(",") if name.strip()}
        unknown = names - {feature.value for feature in Feature}
        if unknown:
            msg = f"LUNA_JISHAKU_DISABLE names unknown features: {', '.join(sorted(unknown))}"
            raise ValueError(msg)

        return cls(
            disabled=frozenset(Feature(name) for name in names),
            retain=env.get("LUNA_JISHAKU_RETAIN", "").lower() in _TRUE,
            underscore=env.get("LUNA_JISHAKU_NO_UNDERSCORE", "").lower() not in _TRUE,
            shell_timeout=float(env.get("LUNA_JISHAKU_SHELL_TIMEOUT", "120")),
        )
