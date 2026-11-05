"""Where the CLI finds secrets. Tokens are read from the environment or a file and never echoed."""

from __future__ import annotations

import os
from pathlib import Path

__all__ = ("TokenMissingError", "load_env_file", "read_token")

TOKEN_ENV = "DISCORD_TOKEN"  # noqa: S105 - the variable name, not a token


class TokenMissingError(RuntimeError):
    pass


def load_env_file(path: Path) -> list[str]:
    """Loads ``KEY=VALUE`` lines into ``os.environ`` and returns the names it set.

    Variables already set win, so a value exported in the shell overrides the file, the same
    precedence as ``uv run --env-file``.
    """
    loaded: list[str] = []
    for raw in path.read_text(encoding="utf-8").splitlines():
        line = raw.strip()
        if not line or line.startswith("#"):
            continue
        key, sep, value = line.removeprefix("export ").partition("=")
        key = key.strip()
        if not sep or not key:
            continue
        value = value.strip()
        if len(value) >= 2 and value[0] == value[-1] and value[0] in {'"', "'"}:  # noqa: PLR2004
            value = value[1:-1]
        if key not in os.environ:
            os.environ[key] = value
            loaded.append(key)
    return loaded


def read_token(token_file: Path | None = None, env: str = TOKEN_ENV) -> str:
    if token_file is not None:
        token = token_file.read_text(encoding="utf-8").strip()
        source = str(token_file)
    else:
        token = os.environ.get(env, "").strip()
        source = f"${env}"
    if not token:
        raise TokenMissingError(f"no token in {source}; set {env}, or pass --token-file or --env-file")
    # A pasted "Bot xxx" header value would otherwise be sent as "Bot Bot xxx".
    return token.removeprefix("Bot ").strip()
