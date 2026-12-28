"""Small values a bot keeps across restarts. Keys go under ``prefix``; failures raise ``luna.errors.RedisError``."""

from __future__ import annotations

from luna._native import RedisStore as Redis

__all__ = ("Redis",)
