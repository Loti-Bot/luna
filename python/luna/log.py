"""Routes the Rust core's diagnostics into :mod:`logging`, on loggers named ``luna.core.<area>``."""

from __future__ import annotations

import atexit
import logging
import os
import sys
import threading
import time

from luna._native import LogEvent, LogStats, log_configure, log_drain, log_stats, log_wait

__all__ = ("CORE_LOGGER", "TRACE", "flush", "install", "refresh", "stats", "uninstall")

CORE_LOGGER = "luna.core"
TRACE = 5

_REFRESH_SECONDS = 1.0
_MAX_LEVEL = 255
_PREFIX = CORE_LOGGER + "."

_emit_lock = threading.Lock()
_state_lock = threading.Lock()
_stop = threading.Event()
_thread: threading.Thread | None = None
_pushed_levels: list[tuple[str, int]] | None = None
_exit_hooks_registered = False


def _threshold(logger: logging.Logger) -> int:
    if logger.disabled:
        return _MAX_LEVEL
    level = logger.getEffectiveLevel()
    disabled_level = logging.root.manager.disable
    # logging.disable(level) turns off that level and everything below it.
    lowest_enabled = disabled_level + 1 if disabled_level else 0
    return min(max(level, lowest_enabled), _MAX_LEVEL)


def _levels() -> list[tuple[str, int]]:
    table = [(CORE_LOGGER, _threshold(logging.getLogger(CORE_LOGGER)))]
    # Any child may have its own level; Rust applies the closest ancestor's, as Python does.
    for name, logger in list(logging.root.manager.loggerDict.items()):
        if name.startswith(_PREFIX) and isinstance(logger, logging.Logger):
            table.append((name, _threshold(logger)))
    return table


def refresh() -> None:
    """Pushes the current ``luna.core`` logger levels to the native core."""
    global _pushed_levels  # noqa: PLW0603
    table = _levels()
    with _state_lock:
        # After uninstall nothing drains the queue, so enabling events would only fill it.
        if _stop.is_set() or table == _pushed_levels:
            return
        log_configure(table)
        _pushed_levels = table


def _emit(event: LogEvent) -> None:
    logger = logging.getLogger(event.logger)
    if not logger.isEnabledFor(event.level):
        return

    record = logger.makeRecord(
        event.logger,
        event.level,
        event.file or "<rust>",
        event.line or 0,
        event.message,
        (),
        None,
        extra={"fields": dict(event.fields)},
    )
    # The Rust side's time and thread, not those of the thread logging it here.
    record.created = event.created
    record.msecs = (event.created - int(event.created)) * 1000
    if event.thread is not None:
        record.threadName = event.thread

    logger.handle(record)


def flush() -> None:
    """Logs every queued event now, on the calling thread.

    That includes any the background thread had already taken.
    """
    with _emit_lock:
        while batch := log_drain():
            for event in batch:
                _emit(event)


def _run(stop: threading.Event) -> None:
    last_refresh = time.monotonic()
    while not stop.is_set():
        if log_wait(_REFRESH_SECONDS):
            flush()

        now = time.monotonic()
        if now - last_refresh >= _REFRESH_SECONDS:
            refresh()
            last_refresh = now


def install() -> None:
    """Starts forwarding. Safe to call more than once."""
    global _thread, _exit_hooks_registered  # noqa: PLW0603
    if logging.getLevelName(TRACE) == f"Level {TRACE}":
        logging.addLevelName(TRACE, "TRACE")

    _stop.clear()
    refresh()

    with _state_lock:
        if _thread is not None and _thread.is_alive():
            return

        _thread = threading.Thread(target=_run, args=(_stop,), name="luna-log", daemon=True)
        _thread.start()
        if _exit_hooks_registered:
            return

        if sys.platform != "win32":
            # The thread does not survive fork; the queue does, so the child needs its own.
            os.register_at_fork(after_in_child=_after_fork)
        # Errors logged while the bot shuts down would otherwise die with the daemon thread.
        _ = atexit.register(flush)
        _exit_hooks_registered = True


def _after_fork() -> None:
    global _thread, _emit_lock, _state_lock  # noqa: PLW0603
    # The pump may have held these at the moment of the fork; its copy will never release them.
    _emit_lock = threading.Lock()
    _state_lock = threading.Lock()
    _thread = None

    if not _stop.is_set():
        install()


def uninstall() -> None:
    """Stops forwarding and logs whatever was still queued."""
    global _thread, _pushed_levels  # noqa: PLW0603
    with _state_lock:
        thread, _thread = _thread, None
        _stop.set()
        log_configure([])
        _pushed_levels = []

    if thread is not None:
        thread.join()
    flush()


def stats() -> LogStats:
    """Counts of events queued and dropped since the process started, and how many are pending."""
    return log_stats()
