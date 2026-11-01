"""The Redis client Luna uses for sessions and jobs, for small values a bot keeps across restarts.

``await Redis.connect(url, prefix)`` then ``put_bytes``, ``get_bytes`` and ``delete_bytes``. Keys are
namespaced under ``prefix``; failures raise :class:`luna.errors.RedisError`.
"""

from __future__ import annotations

from luna._native import RedisStore as Redis

__all__ = ("Redis",)
