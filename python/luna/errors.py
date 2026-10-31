from __future__ import annotations

import msgspec

from luna._native import (
    DeadWebhook,
    GatewayError,
    InvalidRoute,
    LunaNativeError,
    RedisError,
    RequestsHalted,
    SnapshotError,
    TokenRejected,
    TransportError,
)

__all__ = (
    "BadRequest",
    "DeadWebhook",
    "DiscordServerError",
    "Forbidden",
    "GatewayError",
    "HTTPException",
    "InvalidRoute",
    "LunaError",
    "LunaNativeError",
    "NotFound",
    "RateLimited",
    "RedisError",
    "RequestsHalted",
    "SnapshotError",
    "TokenRejected",
    "TransportError",
    "Unauthorized",
)


class LunaError(Exception):
    """Base class for errors raised by the Python layer."""


class _ErrorBody(msgspec.Struct):
    code: int = 0
    message: str = ""
    errors: msgspec.Raw | None = None


class HTTPException(LunaError):
    """Discord answered with a non-2xx status."""

    status: int
    code: int
    text: str
    errors: str | None

    def __init__(self, status: int, body: bytes) -> None:
        self.status = status
        try:
            parsed = msgspec.json.decode(body, type=_ErrorBody)
        except msgspec.DecodeError:
            parsed = _ErrorBody(message=body[:200].decode(errors="replace"))
        self.code = parsed.code
        self.text = parsed.message
        self.errors = bytes(parsed.errors).decode() if parsed.errors is not None else None
        super().__init__(f"{status} (code {self.code}): {self.text}")


class BadRequest(HTTPException): ...


class Unauthorized(HTTPException): ...


class Forbidden(HTTPException): ...


class NotFound(HTTPException): ...


class RateLimited(HTTPException):
    """Retries were exhausted. ``retry_after`` is how long Discord asked to wait."""

    retry_after: float

    def __init__(self, status: int, body: bytes, retry_after: float) -> None:
        super().__init__(status, body)
        self.retry_after = retry_after


class DiscordServerError(HTTPException): ...


_BY_STATUS: dict[int, type[HTTPException]] = {400: BadRequest, 401: Unauthorized, 403: Forbidden, 404: NotFound}
_TOO_MANY_REQUESTS = 429
_SERVER_ERROR = 500


def http_error(status: int, body: bytes, retry_after: float | None) -> HTTPException:
    if status == _TOO_MANY_REQUESTS:
        return RateLimited(status, body, retry_after or 0.0)
    cls = _BY_STATUS.get(status) or (DiscordServerError if status >= _SERVER_ERROR else HTTPException)
    return cls(status, body)
