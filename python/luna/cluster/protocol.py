"""Messages between the supervisor and its workers, one JSON object per line.

They travel over the worker's stdin and a private duplicate of its stdout, never a socket,
so no other local user or process can drive a worker or read its session ids.

Newer messages and fields are optional on both sides, so a supervisor and workers from
different releases keep working during a rolling restart: a worker lists what it supports in
``Booted.features`` and the supervisor only relies on those.
"""

from __future__ import annotations

import asyncio
import subprocess
import sys
from collections.abc import Mapping, Sequence

import msgspec

__all__ = (
    "DISPATCH_ACK",
    "Booted",
    "Command",
    "DispatchSet",
    "Freeze",
    "Frozen",
    "Peer",
    "Peers",
    "Ready",
    "Reply",
    "SetDispatch",
    "Shutdown",
    "Start",
    "Started",
    "Stopped",
    "SupervisorMessage",
    "WorkerMessage",
    "decode_supervisor",
    "decode_worker",
    "encode",
    "spawn_worker",
)

DISPATCH_ACK = "dispatch-ack"
"""Feature: the worker answers ``SetDispatch(ack=True)`` with :class:`DispatchSet`."""


class Booted(msgspec.Struct, tag="booted", tag_field="type"):
    """The worker imported its code and ran ``setup_hook``; it has not connected yet."""

    pid: int
    mesh: str | None = None
    """``host:port`` where other clusters reach this worker's mesh node, if it runs one."""
    features: list[str] = msgspec.field(default_factory=list[str])
    """Optional protocol features this worker understands, such as :data:`DISPATCH_ACK`."""


class Started(msgspec.Struct, tag="started", tag_field="type"):
    pass


class Ready(msgspec.Struct, tag="ready", tag_field="type"):
    """Every shard in the worker reached READY or RESUMED."""

    shard_ids: list[int]


class Frozen(msgspec.Struct, tag="frozen", tag_field="type"):
    sessions: list[str]
    """``SessionState.to_json()`` for each shard."""


class Stopped(msgspec.Struct, tag="stopped", tag_field="type"):
    pass


class DispatchSet(msgspec.Struct, tag="dispatch_set", tag_field="type"):
    """Event delivery is now ``enabled``; sent only when :class:`SetDispatch` asked for it."""

    enabled: bool


class Reply(msgspec.Struct, tag="reply", tag_field="type"):
    """The outcome of the :class:`Command` with the same ``id``."""

    id: int
    ok: bool
    text: str


class Start(msgspec.Struct, tag="start", tag_field="type"):
    sessions: list[str] = msgspec.field(default_factory=list[str])
    dispatch: bool = True
    snapshot: str | None = None


class Freeze(msgspec.Struct, tag="freeze", tag_field="type"):
    snapshot: str | None = None


class SetDispatch(msgspec.Struct, tag="set_dispatch", tag_field="type"):
    enabled: bool
    ack: bool = False
    """Answer with :class:`DispatchSet` once the change has taken effect."""


class Shutdown(msgspec.Struct, tag="shutdown", tag_field="type"):
    pass


class Command(msgspec.Struct, tag="command", tag_field="type"):
    """An operator command for the bot itself, answered by ``Bot.on_supervisor_command``."""

    id: int
    name: str
    args: list[str] = msgspec.field(default_factory=list[str])


class Peer(msgspec.Struct, frozen=True):
    cluster_id: int
    address: str
    """``host:port`` of the cluster's mesh node."""
    shard_ids: list[int]


class Peers(msgspec.Struct, tag="peers", tag_field="type"):
    """The clusters this worker can reach over the mesh. Sent again whenever one moves."""

    shard_count: int
    peers: list[Peer]


type WorkerMessage = Booted | Started | Ready | Frozen | Stopped | Reply | DispatchSet
type SupervisorMessage = Start | Freeze | SetDispatch | Shutdown | Command | Peers

_worker: msgspec.json.Decoder[WorkerMessage] = msgspec.json.Decoder(
    Booted | Started | Ready | Frozen | Stopped | Reply | DispatchSet
)
_supervisor: msgspec.json.Decoder[SupervisorMessage] = msgspec.json.Decoder(
    Start | Freeze | SetDispatch | Shutdown | Command | Peers
)
_encoder = msgspec.json.Encoder()


def encode(message: WorkerMessage | SupervisorMessage) -> bytes:
    return _encoder.encode(message) + b"\n"


def decode_worker(line: bytes) -> WorkerMessage:
    return _worker.decode(line)


def decode_supervisor(line: bytes) -> SupervisorMessage:
    return _supervisor.decode(line)


async def spawn_worker(command: Sequence[str], env: Mapping[str, str]) -> asyncio.subprocess.Process:
    """Starts a worker with the protocol pipes, in its own process group.

    A terminal's Ctrl+C goes to the whole foreground group. Workers stay out of it so the
    supervisor (or node) alone decides how they stop: it drains them with ``Shutdown``, and if
    it dies outright they see stdin close and shut down by themselves.
    """
    if sys.platform == "win32":
        return await asyncio.create_subprocess_exec(
            *command,
            stdin=asyncio.subprocess.PIPE,
            stdout=asyncio.subprocess.PIPE,
            stderr=None,
            env=dict(env),
            creationflags=subprocess.CREATE_NEW_PROCESS_GROUP,
        )
    return await asyncio.create_subprocess_exec(
        *command,
        stdin=asyncio.subprocess.PIPE,
        stdout=asyncio.subprocess.PIPE,
        stderr=None,
        env=dict(env),
        process_group=0,
    )
