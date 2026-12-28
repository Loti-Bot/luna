from __future__ import annotations

import asyncio
import contextlib
import os
import shlex
import shutil
import sys
from collections.abc import Awaitable, Callable
from dataclasses import dataclass

__all__ = ("ShellResult", "python_command", "run_shell", "shell_argv")

_CHUNK = 4096


@dataclass(frozen=True, slots=True)
class ShellResult:
    output: str
    returncode: int | None
    """None when the command was killed for running past the timeout."""


def shell_argv(command: str) -> list[str]:
    """PowerShell on Windows, ``$SHELL`` (or ``/bin/sh``) elsewhere."""
    if sys.platform == "win32":
        executable = shutil.which("pwsh") or shutil.which("powershell") or "powershell"
        return [executable, "-NoProfile", "-NonInteractive", "-Command", command]
    return [os.environ.get("SHELL") or "/bin/sh", "-c", command]


def python_command(args: str) -> str:
    """A shell command line running this interpreter, quoted for the shell :func:`shell_argv` picks."""
    if sys.platform == "win32":
        return f"& '{sys.executable.replace("'", "''")}' {args}"
    return f"{shlex.quote(sys.executable)} {args}"


async def run_shell(
    command: str, *, time_limit: float, on_output: Callable[[str], Awaitable[None]] | None = None
) -> ShellResult:
    """Runs ``command`` with stderr merged into stdout and stdin closed.

    ``on_output`` gets the output so far each time more arrives. The process is killed when
    ``time_limit`` runs out or the calling task is cancelled, as ``jsk cancel`` does.
    """
    argv = shell_argv(command)
    process = await asyncio.create_subprocess_exec(
        *argv, stdin=asyncio.subprocess.DEVNULL, stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.STDOUT
    )
    stdout = process.stdout
    assert stdout is not None, "stdout is a pipe"
    chunks: list[str] = []

    async def pump() -> None:
        while chunk := await stdout.read(_CHUNK):
            chunks.append(chunk.decode(errors="replace"))
            if on_output is not None:
                await on_output("".join(chunks))

    try:
        async with asyncio.timeout(time_limit):
            await pump()
            returncode = await process.wait()
    except TimeoutError:
        returncode = None
    finally:
        if process.returncode is None:
            with contextlib.suppress(ProcessLookupError):
                process.kill()
            _ = await asyncio.shield(process.wait())

    return ShellResult("".join(chunks), returncode)
