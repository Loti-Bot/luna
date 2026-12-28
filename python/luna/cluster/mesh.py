"""Requests and messages between clusters: ``bot.cluster``."""

from __future__ import annotations

import asyncio
import contextlib
import logging
import os
from collections.abc import Awaitable, Callable, Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import overload, override

import msgspec

from luna._native import MeshError, MeshMessage, MeshNode, MeshRemoteError, shard_for_guild
from luna.cluster.protocol import Peer, Peers
from luna.errors import ClusterRequestError, ClusterTimeout

__all__ = ("ClusterClient", "ClusterHandler", "ClusterMessage", "MeshSettings", "peers_from")

_log = logging.getLogger("luna.cluster")
_encoder = msgspec.msgpack.Encoder()

type ClusterHandler = Callable[[ClusterMessage], Awaitable[object]]


class ClusterMessage:
    __slots__: tuple[str, ...] = ("_raw", "source", "topic")

    source: int
    topic: str
    _raw: bytes

    def __init__(self, source: int, topic: str, raw: bytes) -> None:
        self.source = source
        self.topic = topic
        self._raw = raw

    @property
    def raw(self) -> bytes:
        return self._raw

    def decode[T](self, type: type[T]) -> T:  # noqa: A002 - mirrors msgspec's keyword
        return msgspec.msgpack.decode(self._raw, type=type)

    @override
    def __repr__(self) -> str:
        return f"ClusterMessage(source={self.source}, topic={self.topic!r}, len={len(self._raw)})"


def _ports(raw: str) -> tuple[int, int]:
    low, _, high = raw.partition("-")
    return int(low), int(high or low)


@dataclass(frozen=True, slots=True)
class MeshSettings:
    """Where a worker's mesh node listens, passed to it in ``LUNA_MESH_*`` environment variables
    so the secret never appears on a command line."""

    secret: bytes
    host: str = "127.0.0.1"
    ports: tuple[int, int] = (0, 0)
    advertise: str | None = None
    """Host other clusters dial; defaults to ``host``. Required when binding a wildcard address."""
    tls_cert: Path | None = None
    tls_key: Path | None = None
    tls_ca: Path | None = None
    max_frame: int = 16 * 1024 * 1024

    @classmethod
    def from_env(cls) -> MeshSettings | None:
        secret = os.environ.get("LUNA_MESH_SECRET")
        if not secret:
            return None

        def path(name: str) -> Path | None:
            value = os.environ.get(name)
            return Path(value) if value else None

        return cls(
            secret=bytes.fromhex(secret),
            host=os.environ.get("LUNA_MESH_HOST", "127.0.0.1"),
            ports=_ports(os.environ.get("LUNA_MESH_PORTS", "0")),
            advertise=os.environ.get("LUNA_MESH_ADVERTISE") or None,
            tls_cert=path("LUNA_MESH_TLS_CERT"),
            tls_key=path("LUNA_MESH_TLS_KEY"),
            tls_ca=path("LUNA_MESH_TLS_CA"),
        )

    def env(self) -> dict[str, str]:
        variables = {
            "LUNA_MESH_SECRET": self.secret.hex(),
            "LUNA_MESH_HOST": self.host,
            "LUNA_MESH_PORTS": f"{self.ports[0]}-{self.ports[1]}",
        }
        if self.advertise:
            variables["LUNA_MESH_ADVERTISE"] = self.advertise

        for name, path in (
            ("LUNA_MESH_TLS_CERT", self.tls_cert),
            ("LUNA_MESH_TLS_KEY", self.tls_key),
            ("LUNA_MESH_TLS_CA", self.tls_ca),
        ):
            if path is not None:
                variables[name] = str(path)

        return variables


def _format_host(host: str) -> str:
    return f"[{host}]" if ":" in host and not host.startswith("[") else host


def _failure(cluster: int, error: BaseException, within: float) -> ClusterRequestError:
    match error:
        case ClusterRequestError():
            return error
        case TimeoutError():
            return ClusterTimeout(cluster, f"no reply within {within:g}s")
        case MeshRemoteError():
            text: object = error.args[2] if len(error.args) > 2 else str(error)  # noqa: PLR2004 - (message, cluster, text)
            return ClusterRequestError(cluster, str(text))
        case _:
            return ClusterRequestError(cluster, str(error) or type(error).__name__)


class ClusterClient:
    """Talks to the bot's other clusters. Available as ``bot.cluster``."""

    max_concurrent_handlers: int
    _shards: Callable[[], tuple[list[int], int]]
    _handlers: dict[str, ClusterHandler]
    _node: MeshNode | None
    _settings: MeshSettings | None
    _id: int
    _peers: Peers | None
    _owners: dict[int, int]
    _serving: asyncio.Task[None] | None
    _tasks: set[asyncio.Task[None]]
    _slots: asyncio.Semaphore

    def __init__(
        self,
        shards: Callable[[], tuple[list[int], int]],
        *,
        cluster_id: int | None = None,
        settings: MeshSettings | None = None,
        max_concurrent_handlers: int = 512,
    ) -> None:
        self._shards = shards
        self._id = cluster_id if cluster_id is not None else int(os.environ.get("LUNA_CLUSTER_ID", "0"))
        self._settings = settings
        self.max_concurrent_handlers = max_concurrent_handlers
        self._handlers = {}
        self._node = None
        self._peers = None
        self._owners = {}
        self._serving = None
        self._tasks = set()
        self._slots = asyncio.Semaphore(max_concurrent_handlers)

    @property
    def id(self) -> int:
        return self._id

    @property
    def address(self) -> str | None:
        """``host:port`` other clusters dial, or ``None`` without a mesh node."""
        if self._node is None or self._settings is None:
            return None

        host, port = self._node.address
        return f"{_format_host(self._settings.advertise or host)}:{port}"

    @property
    def clusters(self) -> list[int]:
        """Every cluster id currently reachable, this one included."""
        if self._peers is None:
            return [self._id]
        return sorted({peer.cluster_id for peer in self._peers.peers} | {self._id})

    @property
    def shard_count(self) -> int:
        return self._peers.shard_count if self._peers is not None else self._shards()[1]

    def cluster_for_shard(self, shard_id: int) -> int:
        if self._peers is None:
            return self._id
        try:
            return self._owners[shard_id]
        except KeyError:
            raise ClusterRequestError(-1, f"no cluster runs shard {shard_id}") from None

    def cluster_for_guild(self, guild_id: int) -> int:
        """The cluster whose shard receives this guild's events, and so holds it in cache."""
        shard_count = self.shard_count
        return self.cluster_for_shard(shard_for_guild(guild_id, shard_count)) if shard_count else self._id

    def handler(self, topic: str) -> Callable[[ClusterHandler], ClusterHandler]:
        def decorator(handler: ClusterHandler) -> ClusterHandler:
            self.add_handler(topic, handler)
            return handler

        return decorator

    def add_handler(self, topic: str, fn: ClusterHandler) -> None:
        if topic in self._handlers:
            raise ValueError(f"a handler for {topic!r} is already registered")
        self._handlers[topic] = fn

    def remove_handler(self, topic: str) -> ClusterHandler | None:
        return self._handlers.pop(topic, None)

    @overload
    async def request(self, cluster: int, topic: str, payload: object = None, *, within: float = 10.0) -> object: ...
    @overload
    async def request[T](
        self,
        cluster: int,
        topic: str,
        payload: object = None,
        *,
        type: type[T],
        within: float = 10.0,
    ) -> T: ...
    async def request(
        self,
        cluster: int,
        topic: str,
        payload: object = None,
        *,
        type: type[object] = object,  # noqa: A002
        within: float = 10.0,
    ) -> object:
        """Runs ``topic``'s handler on ``cluster`` and returns its result decoded as ``type``.

        Raises :class:`~luna.errors.ClusterRequestError` if the handler raised or the cluster
        could not be reached, and :class:`~luna.errors.ClusterTimeout` after ``within`` seconds.
        """
        body = _encoder.encode(payload)
        try:
            if self._node is None:
                raw = await asyncio.wait_for(self._local(cluster, topic, body), within)
            else:
                raw = await self._node.request(cluster, topic, body, within)
        except (MeshError, TimeoutError, ClusterRequestError) as error:
            raise _failure(cluster, error, within) from error

        return msgspec.msgpack.decode(raw, type=type)

    @overload
    async def request_guild(
        self, guild_id: int, topic: str, payload: object = None, *, within: float = 10.0
    ) -> object: ...
    @overload
    async def request_guild[T](
        self,
        guild_id: int,
        topic: str,
        payload: object = None,
        *,
        type: type[T],
        within: float = 10.0,
    ) -> T: ...
    async def request_guild(
        self,
        guild_id: int,
        topic: str,
        payload: object = None,
        *,
        type: type[object] = object,  # noqa: A002
        within: float = 10.0,
    ) -> object:
        return await self.request(self.cluster_for_guild(guild_id), topic, payload, type=type, within=within)

    @overload
    async def broadcast(
        self, topic: str, payload: object = None, *, within: float = 10.0, include_self: bool = True
    ) -> Mapping[int, object | ClusterRequestError]: ...
    @overload
    async def broadcast[T](
        self,
        topic: str,
        payload: object = None,
        *,
        type: type[T],
        within: float = 10.0,
        include_self: bool = True,
    ) -> Mapping[int, T | ClusterRequestError]: ...
    async def broadcast(
        self,
        topic: str,
        payload: object = None,
        *,
        type: type[object] = object,  # noqa: A002
        within: float = 10.0,
        include_self: bool = True,
    ) -> Mapping[int, object | ClusterRequestError]:
        """Runs ``topic``'s handler on every cluster at once. A cluster that fails has its
        :class:`~luna.errors.ClusterRequestError` as its value; this never raises."""
        targets = self._targets(include_self=include_self)
        body = _encoder.encode(payload)
        raw: Sequence[tuple[int, bytes | BaseException]]
        if self._node is None:
            outcomes = await asyncio.gather(
                *(asyncio.wait_for(self._local(cluster, topic, body), within) for cluster in targets),
                return_exceptions=True,
            )
            raw = list(zip(targets, outcomes, strict=True))
        else:
            raw = await self._node.request_many(targets, topic, body, within)

        results: dict[int, object | ClusterRequestError] = {}
        for cluster, outcome in raw:
            if isinstance(outcome, BaseException):
                results[cluster] = _failure(cluster, outcome, within)
                continue
            try:
                results[cluster] = msgspec.msgpack.decode(outcome, type=type)
            except (msgspec.DecodeError, msgspec.ValidationError) as error:
                results[cluster] = ClusterRequestError(cluster, f"reply did not decode: {error}")

        return results

    def _targets(self, *, include_self: bool) -> list[int]:
        return [cluster for cluster in self.clusters if include_self or cluster != self._id]

    async def send(self, cluster: int, topic: str, payload: object = None) -> None:
        """Delivers a message to ``cluster``'s handler without waiting for it to run."""
        body = _encoder.encode(payload)
        try:
            if self._node is None:
                if cluster != self._id:
                    raise ClusterRequestError(cluster, "this worker has no mesh; only its own cluster is reachable")  # noqa: TRY301
                self._serve_local(topic, body)
            else:
                await self._node.send(cluster, topic, body)
        except (MeshError, ClusterRequestError) as error:
            raise _failure(cluster, error, 0) from error

    async def publish(self, topic: str, payload: object = None, *, include_self: bool = True) -> list[int]:
        """:meth:`send` to every cluster. Returns the clusters that could not be reached."""
        body = _encoder.encode(payload)
        targets = self._targets(include_self=include_self)
        if self._node is None:
            if self._id in targets:
                self._serve_local(topic, body)
            return [cluster for cluster in targets if cluster != self._id]

        node = self._node
        outcomes = await asyncio.gather(
            *(node.send(cluster, topic, body) for cluster in targets), return_exceptions=True
        )
        return [
            cluster for cluster, outcome in zip(targets, outcomes, strict=True) if isinstance(outcome, BaseException)
        ]

    async def start(self) -> None:
        if self._node is not None or self._settings is None:
            return

        settings = self._settings
        self._node = await MeshNode.bind(
            self._id,
            settings.secret,
            host=settings.host,
            ports=settings.ports,
            tls_cert=settings.tls_cert,
            tls_key=settings.tls_key,
            tls_ca=settings.tls_ca,
            max_frame=settings.max_frame,
        )
        self._serving = asyncio.create_task(self._serve(self._node), name="luna-cluster-mesh")
        _log.info("cluster %d mesh listening on %s", self._id, self.address)

    def set_peers(self, peers: Peers) -> None:
        self._peers = peers
        self._owners = {shard_id: peer.cluster_id for peer in peers.peers for shard_id in peer.shard_ids}
        if self._node is not None:
            self._node.set_peers({peer.cluster_id: peer.address for peer in peers.peers})

    async def close(self) -> None:
        if self._node is not None:
            self._node.close()
        if self._serving is not None:
            with contextlib.suppress(asyncio.CancelledError):
                await self._serving
            self._serving = None
        if self._tasks:
            _ = await asyncio.wait(self._tasks, timeout=10)

    async def _serve(self, node: MeshNode) -> None:
        while batch := await node.next_messages():
            for message in batch:
                # Waiting here stops reading the mesh, which pushes back on the senders.
                _ = await self._slots.acquire()
                task = asyncio.create_task(self._handle(message))
                self._tasks.add(task)
                task.add_done_callback(self._finished)

    def _finished(self, task: asyncio.Task[None]) -> None:
        self._tasks.discard(task)
        self._slots.release()

    async def _run(self, source: int, topic: str, body: bytes) -> bytes:
        handler = self._handlers.get(topic)
        if handler is None:
            raise LookupError(f"no handler for {topic!r}")
        return _encoder.encode(await handler(ClusterMessage(source, topic, body)))

    async def _handle(self, message: MeshMessage) -> None:
        try:
            reply = await self._run(message.source, message.topic, message.body)
        except Exception as error:  # noqa: BLE001 - reported to the requester, never fatal here
            if message.is_request:
                await message.fail(str(error) or type(error).__name__)
            else:
                _log.exception("cluster message %r from %d failed", message.topic, message.source)
            return
        if message.is_request:
            await message.reply(reply)

    async def _local(self, cluster: int, topic: str, body: bytes) -> bytes:
        if cluster != self._id:
            raise ClusterRequestError(cluster, "this worker has no mesh; only its own cluster is reachable")
        try:
            return await self._run(self._id, topic, body)
        except Exception as error:
            raise ClusterRequestError(cluster, str(error) or type(error).__name__) from error

    def _serve_local(self, topic: str, body: bytes) -> None:
        async def run() -> None:
            try:
                _ = await self._run(self._id, topic, body)
            except Exception:  # noqa: BLE001 - logged; a message has no requester to tell
                _log.exception("cluster message %r failed", topic)

        task = asyncio.create_task(run())
        self._tasks.add(task)
        task.add_done_callback(self._tasks.discard)


def peers_from(entries: Sequence[tuple[int, str, Sequence[int]]], shard_count: int) -> Peers:
    """Builds a peer table by hand, for running clusters without a supervisor."""
    return Peers(
        shard_count, [Peer(cluster_id, address, list(shard_ids)) for cluster_id, address, shard_ids in entries]
    )
