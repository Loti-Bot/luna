"""The control link between a supervisor and the ``luna-node`` agents on other hosts.

The node dials. Both sides prove they hold ``LUNA_CLUSTER_SECRET`` with a mutual HMAC-SHA256
challenge over fresh nonces, then exchange JSON lines. Only an ``ssl`` context encrypts them.
"""

from __future__ import annotations

import asyncio
import contextlib
import hashlib
import hmac
import secrets
import ssl as _ssl

import msgspec

__all__ = (
    "LINK_LIMIT",
    "MIN_SECRET",
    "Kill",
    "Link",
    "LinkError",
    "NodeHello",
    "NodeMessage",
    "Ping",
    "Pong",
    "Refused",
    "Spawn",
    "SpawnFailed",
    "Spawned",
    "SupervisorOrder",
    "ToWorker",
    "WorkerExited",
    "WorkerOutput",
    "accept_link",
    "mesh_secret",
    "open_link",
)

_MAGIC = b"LUNALINK\x01"
_NONCE_BYTES = 32
_MAC_BYTES = 32
_HANDSHAKE_TIMEOUT = 10.0
LINK_LIMIT = 64 * 1024 * 1024
"""Longest line either side accepts, in bytes."""
MIN_SECRET = 16


class LinkError(ConnectionError):
    pass


def mesh_secret(cluster_secret: bytes) -> bytes:
    """The key workers authenticate mesh links with, derived so the control-link key itself
    never reaches a worker's environment."""
    return hmac.new(cluster_secret, b"luna-mesh-key", hashlib.sha256).digest()


class NodeHello(msgspec.Struct, tag="hello", tag_field="type"):
    name: str
    capacity: int
    version: int = 1


class Spawned(msgspec.Struct, tag="spawned", tag_field="type"):
    key: str
    pid: int


class SpawnFailed(msgspec.Struct, tag="spawn_failed", tag_field="type"):
    key: str
    error: str


class WorkerOutput(msgspec.Struct, tag="output", tag_field="type"):
    key: str
    line: msgspec.Raw
    """A worker's protocol line, relayed without decoding it."""


class WorkerExited(msgspec.Struct, tag="exited", tag_field="type"):
    key: str
    code: int


class Pong(msgspec.Struct, tag="pong", tag_field="type"):
    pass


class Spawn(msgspec.Struct, tag="spawn", tag_field="type"):
    key: str
    env: dict[str, str]
    """``LUNA_*`` variables for the worker; the node adds its own environment and mesh settings."""


class ToWorker(msgspec.Struct, tag="to_worker", tag_field="type"):
    key: str
    line: msgspec.Raw


class Kill(msgspec.Struct, tag="kill", tag_field="type"):
    key: str


class Ping(msgspec.Struct, tag="ping", tag_field="type"):
    pass


class Refused(msgspec.Struct, tag="refused", tag_field="type"):
    reason: str


type NodeMessage = NodeHello | Spawned | SpawnFailed | WorkerOutput | WorkerExited | Pong
type SupervisorOrder = Spawn | ToWorker | Kill | Ping | Refused

_from_node: msgspec.json.Decoder[NodeMessage] = msgspec.json.Decoder(
    NodeHello | Spawned | SpawnFailed | WorkerOutput | WorkerExited | Pong
)
_from_supervisor: msgspec.json.Decoder[SupervisorOrder] = msgspec.json.Decoder(Spawn | ToWorker | Kill | Ping | Refused)
_encoder = msgspec.json.Encoder()


def _mac(secret: bytes, label: bytes, dialer_nonce: bytes, listener_nonce: bytes) -> bytes:
    return hmac.new(secret, label + dialer_nonce + listener_nonce, hashlib.sha256).digest()


def _describe(address: object) -> str:
    match address:
        case (str(host), int(port)) | (str(host), int(port), int(), int()):
            return f"{host}:{port}"
        case _:
            return str(address)


class Link[In, Out]:
    """One authenticated connection. ``send`` buffers without waiting; heartbeats keep the
    buffer drained, and a peer that stops reading is dropped by the other side's timeout."""

    __slots__: tuple[str, ...] = ("_decoder", "_reader", "_writer", "peer")

    _reader: asyncio.StreamReader
    _writer: asyncio.StreamWriter
    _decoder: msgspec.json.Decoder[In]
    peer: str

    def __init__(
        self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter, decoder: msgspec.json.Decoder[In]
    ) -> None:
        self._reader = reader
        self._writer = writer
        self._decoder = decoder
        self.peer = _describe(writer.get_extra_info("peername"))  # pyright: ignore[reportAny]

    @property
    def local_host(self) -> str | None:
        """The local address this connection leaves from: the interface that routes to the peer."""
        name: object = self._writer.get_extra_info("sockname")  # pyright: ignore[reportAny]
        match name:
            case (str(host), int()) | (str(host), int(), int(), int()):
                return host
            case _:
                return None

    @property
    def closing(self) -> bool:
        return self._writer.is_closing()

    def send(self, message: Out) -> None:
        if self._writer.is_closing():
            raise LinkError(f"link to {self.peer} is closed")
        self._writer.write(_encoder.encode(message) + b"\n")

    async def drain(self) -> None:
        await self._writer.drain()

    async def recv(self, within: float | None = None) -> In | None:
        """The next message, or ``None`` when the peer closed the link. Raises ``TimeoutError``
        after ``within`` seconds of silence and :class:`LinkError` on a malformed line."""
        try:
            async with asyncio.timeout(within):
                line = await self._reader.readline()
        except (ConnectionError, _ssl.SSLError):
            return None
        except ValueError as error:  # the line exceeded LINK_LIMIT
            raise LinkError(str(error)) from error

        if not line:
            return None

        try:
            return self._decoder.decode(line)
        except msgspec.DecodeError as error:
            raise LinkError(f"malformed message from {self.peer}: {error}") from error

    async def close(self) -> None:
        if not self._writer.is_closing():
            self._writer.close()
        with contextlib.suppress(ConnectionError, TimeoutError, _ssl.SSLError):
            await asyncio.wait_for(self._writer.wait_closed(), 5)


async def _read_exact(reader: asyncio.StreamReader, byte_count: int) -> bytes:
    try:
        return await reader.readexactly(byte_count)
    except asyncio.IncompleteReadError as error:
        raise LinkError("peer closed the link during the handshake") from error


async def _prove_dialer(reader: asyncio.StreamReader, writer: asyncio.StreamWriter, secret: bytes, where: str) -> None:
    dialer_nonce = secrets.token_bytes(_NONCE_BYTES)
    writer.write(_MAGIC + dialer_nonce)
    await writer.drain()

    head = await _read_exact(reader, len(_MAGIC) + _NONCE_BYTES + _MAC_BYTES)
    if head[: len(_MAGIC)] != _MAGIC:
        raise LinkError(f"{where} is not a Luna supervisor")

    listener_nonce = head[len(_MAGIC) : len(_MAGIC) + _NONCE_BYTES]
    proof = head[len(_MAGIC) + _NONCE_BYTES :]
    if not hmac.compare_digest(proof, _mac(secret, b"luna-link/listener", dialer_nonce, listener_nonce)):
        raise LinkError(f"{where} does not hold the cluster secret")

    writer.write(_mac(secret, b"luna-link/dialer", dialer_nonce, listener_nonce))
    await writer.drain()


async def open_link(
    host: str, port: int, secret: bytes, *, ssl: _ssl.SSLContext | None = None, server_hostname: str | None = None
) -> Link[SupervisorOrder, NodeMessage]:
    reader, writer = await asyncio.wait_for(
        asyncio.open_connection(
            host, port, ssl=ssl, server_hostname=server_hostname if ssl else None, limit=LINK_LIMIT
        ),
        _HANDSHAKE_TIMEOUT,
    )

    try:
        async with asyncio.timeout(_HANDSHAKE_TIMEOUT):
            await _prove_dialer(reader, writer, secret, f"{host}:{port}")
    except BaseException:
        writer.close()
        raise

    return Link(reader, writer, _from_supervisor)


async def accept_link(
    reader: asyncio.StreamReader, writer: asyncio.StreamWriter, secret: bytes
) -> Link[NodeMessage, SupervisorOrder]:
    async with asyncio.timeout(_HANDSHAKE_TIMEOUT):
        head = await _read_exact(reader, len(_MAGIC) + _NONCE_BYTES)
        if head[: len(_MAGIC)] != _MAGIC:
            raise LinkError("peer is not a Luna node")

        dialer_nonce = head[len(_MAGIC) :]
        listener_nonce = secrets.token_bytes(_NONCE_BYTES)
        writer.write(_MAGIC + listener_nonce + _mac(secret, b"luna-link/listener", dialer_nonce, listener_nonce))
        await writer.drain()

        proof = await _read_exact(reader, _MAC_BYTES)
        if not hmac.compare_digest(proof, _mac(secret, b"luna-link/dialer", dialer_nonce, listener_nonce)):
            raise LinkError("node does not hold the cluster secret")

    return Link(reader, writer, _from_node)
