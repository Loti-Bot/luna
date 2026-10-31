"""Messages between the supervisor and its workers, one JSON object per line.

They travel over the worker's stdin and a private duplicate of its stdout, never a socket,
so no other local user or process can drive a worker or read its session ids.
"""

from __future__ import annotations

import msgspec

__all__ = (
    "Booted",
    "Freeze",
    "Frozen",
    "Ready",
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
)


class Booted(msgspec.Struct, tag="booted", tag_field="type"):
    """The worker imported its code and ran ``setup_hook``; it has not connected yet."""

    pid: int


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


class Start(msgspec.Struct, tag="start", tag_field="type"):
    sessions: list[str] = msgspec.field(default_factory=list[str])
    dispatch: bool = True
    snapshot: str | None = None


class Freeze(msgspec.Struct, tag="freeze", tag_field="type"):
    snapshot: str | None = None


class SetDispatch(msgspec.Struct, tag="set_dispatch", tag_field="type"):
    enabled: bool


class Shutdown(msgspec.Struct, tag="shutdown", tag_field="type"):
    pass


type WorkerMessage = Booted | Started | Ready | Frozen | Stopped
type SupervisorMessage = Start | Freeze | SetDispatch | Shutdown

_worker: msgspec.json.Decoder[WorkerMessage] = msgspec.json.Decoder(Booted | Started | Ready | Frozen | Stopped)
_supervisor: msgspec.json.Decoder[SupervisorMessage] = msgspec.json.Decoder(Start | Freeze | SetDispatch | Shutdown)
_encoder = msgspec.json.Encoder()


def encode(message: WorkerMessage | SupervisorMessage) -> bytes:
    return _encoder.encode(message) + b"\n"


def decode_worker(line: bytes) -> WorkerMessage:
    return _worker.decode(line)


def decode_supervisor(line: bytes) -> SupervisorMessage:
    return _supervisor.decode(line)
