from __future__ import annotations

from luna.models.base import Model

__all__ = ("Gateway", "GatewayBot", "SessionStartLimit")


class Gateway(Model, kw_only=True):
    url: str


class SessionStartLimit(Model, kw_only=True):
    total: int
    remaining: int
    reset_after: int
    max_concurrency: int


class GatewayBot(Gateway, kw_only=True):
    shards: int
    session_start_limit: SessionStartLimit
