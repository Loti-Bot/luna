from __future__ import annotations

from collections.abc import Iterable
from typing import cast

import msgspec

from luna._native import DatabaseError as _NativeDatabaseError
from luna._native import (
    DeadWebhook,
    GatewayError,
    InvalidRoute,
    LunaNativeError,
    MeshError,
    RedisError,
    RequestsHalted,
    SnapshotError,
    TokenRejected,
    TransportError,
    VoiceError,
)

__all__ = (
    "BadRequest",
    "ClusterRequestError",
    "ClusterTimeout",
    "DatabaseError",
    "DatabaseUnavailable",
    "DeadWebhook",
    "DiscordServerError",
    "Forbidden",
    "GatewayError",
    "HTTPException",
    "InvalidRoute",
    "LunaError",
    "LunaNativeError",
    "MeshError",
    "NotFound",
    "QueryError",
    "RateLimited",
    "RecordNotFound",
    "RedisError",
    "RequestsHalted",
    "SchemaError",
    "SearchIndexing",
    "SnapshotError",
    "TokenRejected",
    "TransactionClosed",
    "TransactionConflict",
    "TransportError",
    "Unauthorized",
    "UniqueViolation",
    "UnsupportedOperation",
    "VoiceError",
)


class LunaError(Exception):
    """Base class for errors raised by the Python layer."""


class ClusterRequestError(LunaError):
    """A request to another cluster failed: its handler raised, it was unreachable, or no
    handler is registered for the topic there."""

    cluster: int
    text: str

    def __init__(self, cluster: int, text: str) -> None:
        super().__init__(f"cluster {cluster}: {text}")
        self.cluster = cluster
        self.text = text


class ClusterTimeout(ClusterRequestError):
    """The cluster did not answer in time. The handler may still be running there."""


class _ErrorBody(msgspec.Struct):
    code: int = 0
    message: str = ""
    errors: object = None


class HTTPException(LunaError):
    """Discord answered with a non-2xx status.

    ``code`` is Discord's JSON error code (0 when the body had none), ``text`` its message and
    ``errors`` the per-field ``errors`` object as JSON. ``route`` is ``"METHOD /template"``, with
    no IDs or tokens, so it is safe to log and use as a metric label. ``request_id`` identifies
    the request to Discord support (``x-request-id``, or Cloudflare's ``cf-ray``).
    """

    status: int
    code: int
    text: str
    errors: str | None
    route: str | None
    request_id: str | None

    def __init__(self, status: int, body: bytes, *, route: str | None = None, request_id: str | None = None) -> None:
        self.status = status
        self.route = route
        self.request_id = request_id

        try:
            parsed = msgspec.json.decode(body, type=_ErrorBody)
        except msgspec.DecodeError:
            parsed = _ErrorBody(message=body[:200].decode(errors="replace"))

        self.code = parsed.code
        self.text = parsed.message
        self.errors = msgspec.json.encode(parsed.errors).decode() if parsed.errors is not None else None

        message = f"{status} (code {self.code}): {self.text}"
        if route is not None:
            message = f"{route}: {message}"
        if request_id is not None:
            message = f"{message} [request {request_id}]"
        super().__init__(message)


class BadRequest(HTTPException): ...


class Unauthorized(HTTPException): ...


class Forbidden(HTTPException): ...


class NotFound(HTTPException): ...


class _RateLimitBody(msgspec.Struct):
    global_: bool = msgspec.field(default=False, name="global")


class RateLimited(HTTPException):
    """Retries were exhausted. ``retry_after`` is how long Discord asked to wait, and
    ``is_global`` whether the limit was the bot-wide one rather than this route's bucket."""

    retry_after: float
    is_global: bool

    def __init__(
        self,
        status: int,
        body: bytes,
        retry_after: float,
        *,
        route: str | None = None,
        request_id: str | None = None,
    ) -> None:
        super().__init__(status, body, route=route, request_id=request_id)
        self.retry_after = retry_after

        try:
            self.is_global = msgspec.json.decode(body, type=_RateLimitBody).global_
        except msgspec.DecodeError:
            self.is_global = False


class DiscordServerError(HTTPException): ...


class _IndexingBody(msgspec.Struct):
    retry_after: float = 0.0
    documents_indexed: int = 0


class SearchIndexing(LunaError):
    """Search answered 202: the guild is not indexed yet. Retry after ``retry_after`` seconds."""

    retry_after: float
    documents_indexed: int

    def __init__(self, body: bytes) -> None:
        try:
            parsed = msgspec.json.decode(body, type=_IndexingBody)
        except msgspec.DecodeError:
            parsed = _IndexingBody()

        self.retry_after = parsed.retry_after
        self.documents_indexed = parsed.documents_indexed
        super().__init__(f"the guild is still being indexed; retry in {self.retry_after:g}s")


_BY_STATUS: dict[int, type[HTTPException]] = {400: BadRequest, 401: Unauthorized, 403: Forbidden, 404: NotFound}
_TOO_MANY_REQUESTS = 429
_SERVER_ERROR = 500


def http_error(
    status: int,
    body: bytes,
    retry_after: float | None,
    *,
    route: str | None = None,
    request_id: str | None = None,
) -> HTTPException:
    if status == _TOO_MANY_REQUESTS:
        return RateLimited(status, body, retry_after or 0.0, route=route, request_id=request_id)

    error_type = _BY_STATUS.get(status) or (DiscordServerError if status >= _SERVER_ERROR else HTTPException)
    return error_type(status, body, route=route, request_id=request_id)


class DatabaseError(LunaError):
    """Base class for ``luna.database`` errors. ``model`` names the model involved, when known."""

    model: str | None

    def __init__(self, message: str, model: str | None = None) -> None:
        super().__init__(message)
        self.model = model


class DatabaseUnavailable(DatabaseError):
    """The URL was malformed or the server could not be reached."""


class SchemaError(DatabaseError):
    """A model cannot be stored on this backend, or ``push()`` cannot migrate it safely."""


class QueryError(DatabaseError):
    """A ``where``, ``data`` or ``order_by`` argument does not fit the model."""


class RecordNotFound(DatabaseError):
    """``update``, ``delete`` or a ``*_or_raise`` lookup matched no record."""


class UniqueViolation(DatabaseError):
    """A record with the same primary key or unique fields exists. ``fields`` names them."""

    fields: tuple[str, ...]

    def __init__(self, message: str, model: str | None = None, fields: tuple[str, ...] = ()) -> None:
        super().__init__(message, model)
        self.fields = fields


class UnsupportedOperation(DatabaseError):
    """The backend cannot do this without changing its meaning, so it refuses."""


class TransactionConflict(DatabaseError):
    """Another write changed the same data first. Running the transaction again is safe."""


class TransactionClosed(DatabaseError):
    """The transaction was already committed or rolled back."""


_DATABASE_ERRORS: dict[str, type[DatabaseError]] = {
    "unavailable": DatabaseUnavailable,
    "schema": SchemaError,
    "query": QueryError,
    "not_found": RecordNotFound,
    "unsupported": UnsupportedOperation,
    "conflict": TransactionConflict,
    "closed": TransactionClosed,
}


def database_error(native: _NativeDatabaseError) -> DatabaseError:
    """Turns the native ``(kind, message, model, fields)`` error into its typed class."""
    args = cast("tuple[object, ...]", native.args)
    match args:
        case ("unique", str(message), str() | None as model, fields):
            field_names = tuple(str(field) for field in cast("Iterable[object]", fields))
            return UniqueViolation(message, model, field_names)
        case (str(kind), str(message), str() | None as model, _):
            return _DATABASE_ERRORS.get(kind, DatabaseError)(message, model)
        case _:
            return DatabaseError(str(native))
