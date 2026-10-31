"""Detects a blocked event loop and names the code that blocked it.

A callback on the loop records a timestamp every ``interval`` seconds. A daemon thread
checks that timestamp; once it is older than ``threshold`` the loop is blocked, and the
thread samples the loop thread's Python stack until the loop runs again. The frame seen
most often across samples is the culprit, reported as ``path:line in function`` together
with the full stack and the total blocked time.

Sampling reads ``sys._current_frames()``, which only works for code holding the GIL.
Time spent inside a C extension that released the GIL still counts toward the duration,
and the reported line is the Python call that entered the extension.
"""

from __future__ import annotations

import asyncio
import logging
import os
import sys
import threading
import time
import traceback
from collections import Counter
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from types import FrameType

__all__ = ("BlockReport", "LoopWatchdog")

_log = logging.getLogger(__name__)
_STDLIB_ASYNCIO = os.path.dirname(asyncio.__file__)  # noqa: PTH120
_THIS_FILE = __file__


@dataclass(frozen=True, slots=True)
class BlockReport:
    duration: float
    """Seconds the loop did not run."""
    location: str
    """``path:line in function`` of the most frequently sampled frame."""
    stack: tuple[str, ...]
    """The stack at the most common location, outermost first."""
    samples: int


def _frames(frame: FrameType | None) -> list[FrameType]:
    out: list[FrameType] = []
    while frame is not None:
        out.append(frame)
        frame = frame.f_back
    out.reverse()
    return out


def _describe(frame: FrameType) -> str:
    code = frame.f_code
    return f"{code.co_filename}:{frame.f_lineno} in {code.co_name}"


class LoopWatchdog:
    __slots__: tuple[str, ...] = (
        "_handle",
        "_last_beat",
        "_loop",
        "_loop_thread",
        "_on_block",
        "_running",
        "_thread",
        "ignore_paths",
        "interval",
        "threshold",
    )

    threshold: float
    interval: float
    ignore_paths: tuple[str, ...]
    _on_block: Callable[[BlockReport], None]
    _loop: asyncio.AbstractEventLoop | None
    _loop_thread: int
    _last_beat: float
    _running: bool
    _thread: threading.Thread | None
    _handle: asyncio.TimerHandle | None

    def __init__(
        self,
        on_block: Callable[[BlockReport], None],
        *,
        threshold: float = 0.25,
        interval: float = 0.05,
        ignore_paths: Sequence[str] = (),
    ) -> None:
        if threshold <= interval:
            msg = "threshold must be larger than interval"
            raise ValueError(msg)
        self.threshold = threshold
        self.interval = interval
        self.ignore_paths = (_STDLIB_ASYNCIO, _THIS_FILE, *ignore_paths)
        self._on_block = on_block
        self._loop = None
        self._loop_thread = 0
        self._last_beat = time.perf_counter()
        self._running = False
        self._thread = None
        self._handle = None

    def _beat(self) -> None:
        self._last_beat = time.perf_counter()
        if self._running and self._loop is not None:
            self._handle = self._loop.call_later(self.interval, self._beat)

    def start(self, loop: asyncio.AbstractEventLoop | None = None) -> None:
        if self._running:
            return
        self._loop = loop or asyncio.get_running_loop()
        self._loop_thread = threading.get_ident()
        self._running = True
        self._beat()
        self._thread = threading.Thread(target=self._watch, name="luna-loop-watchdog", daemon=True)
        self._thread.start()

    def stop(self) -> None:
        self._running = False
        if self._handle is not None:
            self._handle.cancel()
            self._handle = None
        if self._thread is not None and self._thread is not threading.current_thread():
            self._thread.join(timeout=1)
        self._thread = None

    def _culprit(self, frames: list[FrameType]) -> FrameType | None:
        """Innermost frame outside asyncio and the watchdog, i.e. the user's code."""
        for frame in reversed(frames):
            if not frame.f_code.co_filename.startswith(self.ignore_paths):
                return frame
        return frames[-1] if frames else None

    def _sample(self) -> tuple[str, tuple[str, ...]] | None:
        frame = sys._current_frames().get(self._loop_thread)  # noqa: SLF001  # pyright: ignore[reportPrivateUsage]
        frames = _frames(frame)
        culprit = self._culprit(frames)
        if culprit is None:
            return None
        stack = tuple(line.rstrip() for line in traceback.format_list(traceback.extract_stack(culprit)))
        return _describe(culprit), stack

    def _watch(self) -> None:
        locations: Counter[str] = Counter()
        stacks: dict[str, tuple[str, ...]] = {}
        blocked_since: float | None = None
        while self._running:
            time.sleep(self.interval)
            now = time.perf_counter()
            lag = now - self._last_beat
            if lag >= self.threshold:
                if blocked_since is None:
                    blocked_since = self._last_beat
                sample = self._sample()
                if sample is not None:
                    locations[sample[0]] += 1
                    _ = stacks.setdefault(sample[0], sample[1])
                continue
            if blocked_since is not None:
                # Beats are `interval` apart even when nothing blocks.
                duration = max(0.0, self._last_beat - blocked_since - self.interval)
                if locations:
                    location, samples = locations.most_common(1)[0]
                    report = BlockReport(duration, location, stacks[location], samples)
                else:
                    report = BlockReport(duration, "<unknown>", (), 0)
                self._emit(report)
                locations.clear()
                stacks.clear()
                blocked_since = None

    def _emit(self, report: BlockReport) -> None:
        loop = self._loop
        if loop is None or loop.is_closed():
            return
        try:
            _ = loop.call_soon_threadsafe(self._on_block, report)
        except RuntimeError:
            _log.warning("event loop blocked for %.3fs at %s", report.duration, report.location)
