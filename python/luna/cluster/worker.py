"""Worker side of the supervisor protocol. ``Bot.run()`` switches to this automatically when
``LUNA_SUPERVISED=1`` is set, so the same bot file runs standalone or under a supervisor."""

from __future__ import annotations

import asyncio
import logging
import os
import sys
import threading
from collections.abc import Iterator, Sequence
from pathlib import Path
from typing import BinaryIO, Protocol

import msgspec

from luna._native import Cache, SessionState, ShardManager, SnapshotError, load_snapshot
from luna.cluster.mesh import ClusterClient
from luna.cluster.protocol import (
    DISPATCH_ACK,
    Booted,
    Command,
    DispatchSet,
    Freeze,
    Frozen,
    Peers,
    Ready,
    Reply,
    SetDispatch,
    Shutdown,
    Start,
    Started,
    Stopped,
    SupervisorMessage,
    WorkerMessage,
    decode_supervisor,
    encode,
)

__all__ = ("WorkerBot", "WorkerChannel", "run_worker", "stdin_lines", "supervised")

_log = logging.getLogger("luna.cluster")
_READY_STATUSES = frozenset({"ready", "resumed"})
# A shard refused by the daily session-start limit retries on its own; restarting the worker
# would only drop its other shards, so it counts as settled for reporting Ready.
_SETTLED_STATUSES = _READY_STATUSES | {"identify_refused"}


class WorkerBot(Protocol):
    """The lifecycle a worker drives; :class:`luna.Bot` implements it."""

    @property
    def cache(self) -> Cache: ...

    @property
    def shards(self) -> ShardManager: ...

    @property
    def snapshot_key(self) -> bytes | None: ...

    @property
    def cluster(self) -> ClusterClient: ...

    async def prepare(self) -> None: ...

    async def connect(self, sessions: Sequence[SessionState] | None = None, *, dispatch: bool = True) -> None: ...

    async def handoff(self, snapshot_path: Path | None = None) -> list[SessionState]: ...

    async def close(self, *, keep_sessions: bool | None = None) -> None: ...

    def set_dispatch(self, enabled: bool) -> None: ...

    async def on_supervisor_command(self, name: str, args: Sequence[str]) -> str: ...


def supervised() -> bool:
    return os.environ.get("LUNA_SUPERVISED") == "1"


def stdin_lines() -> Iterator[bytes]:
    """Lines from stdin, newline included, read straight from the descriptor.

    Daemon threads read stdin, and one blocked inside ``sys.stdin`` holds its buffer lock, so
    interpreter shutdown aborts with "could not acquire lock for <_io.BufferedReader>".
    """
    fd = sys.stdin.fileno()
    buffer = bytearray()
    while chunk := os.read(fd, 65536):
        start = len(buffer)
        buffer += chunk
        while (end := buffer.find(b"\n", start)) != -1:
            yield bytes(buffer[: end + 1])
            del buffer[: end + 1]
            start = 0
    if buffer:
        yield bytes(buffer)


class WorkerChannel:
    """Protocol messages go to a duplicate of the original stdout; ``print`` and anything
    else writing to stdout is redirected to stderr so it cannot corrupt the stream."""

    __slots__: tuple[str, ...] = ("_inbox", "_out")

    _out: BinaryIO
    _inbox: asyncio.Queue[SupervisorMessage | None]

    def __init__(self, out: BinaryIO, inbox: asyncio.Queue[SupervisorMessage | None]) -> None:
        self._out = out
        self._inbox = inbox

    @classmethod
    def open(cls) -> WorkerChannel:
        _ = sys.stdout.flush()
        out = os.fdopen(os.dup(1), "wb", buffering=0)
        _ = os.dup2(2, 1)
        sys.stdout = sys.stderr
        loop = asyncio.get_running_loop()
        inbox: asyncio.Queue[SupervisorMessage | None] = asyncio.Queue()

        def read() -> None:
            for line in stdin_lines():
                try:
                    message = decode_supervisor(line)
                except msgspec.DecodeError:
                    _log.warning("ignoring malformed supervisor message")
                    continue
                _ = loop.call_soon_threadsafe(inbox.put_nowait, message)
            _ = loop.call_soon_threadsafe(inbox.put_nowait, None)

        threading.Thread(target=read, name="luna-supervisor-reader", daemon=True).start()
        return cls(out, inbox)

    def send(self, message: WorkerMessage) -> None:
        _ = self._out.write(encode(message))

    async def receive(self) -> SupervisorMessage | None:
        """Next message, or ``None`` once the supervisor has gone away."""
        return await self._inbox.get()


async def _report_ready(bot: WorkerBot, channel: WorkerChannel) -> None:
    while True:
        shards = bot.shards.shards()
        if shards and all(s.status in _SETTLED_STATUSES for s in shards):
            channel.send(Ready([s.shard_id for s in shards]))
            return
        await asyncio.sleep(0.5)


async def _answer(bot: WorkerBot, command: Command) -> Reply:
    try:
        text = await bot.on_supervisor_command(command.name, command.args)
    except Exception as e:  # noqa: BLE001 - a failed command is reported, never fatal to the worker
        return Reply(command.id, ok=False, text=str(e) or type(e).__name__)
    return Reply(command.id, ok=True, text=text)


async def _load_handoff(bot: WorkerBot, path: Path) -> None:
    try:
        _ = await load_snapshot(path, bot.cache, key=bot.snapshot_key)
    except SnapshotError as e:
        _log.warning("handoff snapshot unusable, starting with an empty cache: %s", e)
    await asyncio.to_thread(path.unlink, missing_ok=True)


async def _start(bot: WorkerBot, channel: WorkerChannel) -> bool:
    """Boots and connects. ``False`` if the supervisor gave up on this worker before Start."""
    await bot.prepare()
    channel.send(Booted(os.getpid(), mesh=bot.cluster.address, features=[DISPATCH_ACK]))
    # The peer table arrives before Start so the mesh routes from the first event on.
    while isinstance(first := await channel.receive(), Peers):
        bot.cluster.set_peers(first)
    if not isinstance(first, Start):
        await bot.close(keep_sessions=False)
        return False
    if first.snapshot is not None:
        await _load_handoff(bot, Path(first.snapshot))
    sessions = [SessionState.from_json(s) for s in first.sessions]
    await bot.connect(sessions, dispatch=first.dispatch)
    channel.send(Started())
    return True


def _set_dispatch(bot: WorkerBot, channel: WorkerChannel, message: SetDispatch) -> None:
    bot.set_dispatch(message.enabled)
    if message.ack:
        channel.send(DispatchSet(message.enabled))


async def run_worker(bot: WorkerBot) -> None:
    channel = WorkerChannel.open()
    if not await _start(bot, channel):
        return
    ready = asyncio.create_task(_report_ready(bot, channel))

    while True:
        message = await channel.receive()
        match message:
            case Freeze(snapshot=snapshot):
                _ = ready.cancel()
                frozen = await bot.handoff(Path(snapshot) if snapshot else None)
                channel.send(Frozen([s.to_json() for s in frozen]))
                await bot.close()
                return
            case Shutdown() | None:
                _ = ready.cancel()
                # Losing the supervisor keeps the sessions so a restarted supervisor can resume them.
                await bot.close(keep_sessions=message is None)
                if message is not None:
                    channel.send(Stopped())
                return
            case SetDispatch():
                _set_dispatch(bot, channel, message)
            case Peers():
                bot.cluster.set_peers(message)
            case Command():
                channel.send(await _answer(bot, message))
            case Start():
                _log.warning("ignoring duplicate start message")
