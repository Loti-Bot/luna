"""Routes the Rust core's diagnostics into :mod:`logging`.

Gateway, REST rate limit, cache and mesh events from the native core arrive on loggers named
``luna.core.<area>`` (``luna.core.gateway.shard``, ``luna.core.http``, ``luna.core.db.memory``),
so ordinary logging configuration controls them::

    logging.basicConfig(level=logging.INFO)
    logging.getLogger("luna.core.gateway").setLevel(logging.DEBUG)

Levels are pushed down to Rust: an event below its logger's effective level is never recorded,
so it costs nothing. Level changes are picked up within about a second; call :func:`refresh` to
apply one immediately. Rust's TRACE level is forwarded as level 5, named ``TRACE``.

Events are queued by the Rust thread that emits them and logged from a daemon thread, so a
shard never waits on the GIL. Each record's ``created`` time and ``threadName`` are the Rust
side's, ``pathname``/``lineno`` point at the Rust source, and the event's structured fields are
in ``record.fields`` (a ``dict[str, str]``) as well as appended to the message.

``import luna`` calls :func:`install`. If the queue fills (10,000 events) because the logging
thread cannot keep up, newer events are dropped and counted in :func:`stats`.
"""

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

# How often the pump re-reads Python's logger levels when it is otherwise idle.
_REFRESH_SECONDS = 1.0
_MAX_LEVEL = 255
_PREFIX = CORE_LOGGER + "."

_lock = threading.Lock()
_state_lock = threading.Lock()
_stop = threading.Event()
_thread: threading.Thread | None = None
_pushed: list[tuple[str, int]] | None = None
_fork_hook = False


def _threshold(logger: logging.Logger) -> int:
    if logger.disabled:
        return _MAX_LEVEL
    level = logger.getEffectiveLevel()
    # logging.disable(n) turns off n and everything below it.
    disabled_below = logging.root.manager.disable + 1 if logging.root.manager.disable else 0
    return min(max(level, disabled_below), _MAX_LEVEL)


def _levels() -> list[tuple[str, int]]:
    table = [(CORE_LOGGER, _threshold(logging.getLogger(CORE_LOGGER)))]
    # Every existing child, since any of them may have its own level; Rust picks the closest
    # ancestor of each event's logger, which is how Python resolves effective levels too.
    for name, logger in list(logging.root.manager.loggerDict.items()):
        if name.startswith(_PREFIX) and isinstance(logger, logging.Logger):
            table.append((name, _threshold(logger)))
    return table


def refresh() -> None:
    """Pushes the current ``luna.core`` logger levels to the native core."""
    global _pushed  # noqa: PLW0603
    table = _levels()
    with _state_lock:
        # After uninstall nothing drains the queue, so enabling events would only fill it.
        if _stop.is_set() or table == _pushed:
            return
        log_configure(table)
        _pushed = table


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
    record.created = event.created
    record.msecs = (event.created - int(event.created)) * 1000
    if event.thread is not None:
        record.threadName = event.thread
    logger.handle(record)


def flush() -> None:
    """Logs every queued event now, on the calling thread.

    Events emitted before this call are logged by the time it returns, including any the
    background thread had already taken.
    """
    with _lock:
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
    global _thread, _fork_hook  # noqa: PLW0603
    if logging.getLevelName(TRACE) == f"Level {TRACE}":
        logging.addLevelName(TRACE, "TRACE")
    _stop.clear()
    refresh()
    with _state_lock:
        if _thread is not None and _thread.is_alive():
            return
        _thread = threading.Thread(target=_run, args=(_stop,), name="luna-log", daemon=True)
        _thread.start()
        if not _fork_hook:
            if sys.platform != "win32":
                # The thread does not survive fork; the queue does, so the child needs its own.
                os.register_at_fork(after_in_child=_after_fork)
            # Errors logged while the bot shuts down would otherwise die with the daemon thread.
            _ = atexit.register(flush)
            _fork_hook = True


def _after_fork() -> None:
    global _thread, _lock, _state_lock  # noqa: PLW0603
    # The pump may have held these at the moment of the fork; its copy will never release them.
    _lock = threading.Lock()
    _state_lock = threading.Lock()
    _thread = None
    if not _stop.is_set():
        install()


def uninstall() -> None:
    """Stops forwarding and logs whatever was still queued."""
    global _thread, _pushed  # noqa: PLW0603
    with _state_lock:
        thread, _thread = _thread, None
        _stop.set()
        log_configure([])
        _pushed = []
    if thread is not None:
        thread.join()
    flush()


def stats() -> LogStats:
    """Counts of events queued and dropped since the process started, and how many are pending."""
    return log_stats()
