from __future__ import annotations

from luna.errors import LunaError
from luna.models.permissions import Permissions

__all__ = (
    "BadArgument",
    "CheckFailure",
    "CommandError",
    "CommandInvokeError",
    "CommandNotFound",
    "CommandOnCooldown",
    "MissingArgument",
    "MissingPermissions",
    "NoPrivateMessage",
    "NotOwner",
    "TooManyArguments",
)


class CommandError(LunaError):
    """Base for errors raised while resolving or running a command."""


class CommandNotFound(CommandError):
    def __init__(self, name: str) -> None:
        self.name: str = name
        super().__init__(f"no command named {name!r}")


class BadArgument(CommandError):
    def __init__(self, parameter: str, message: str) -> None:
        self.parameter: str = parameter
        super().__init__(f"{parameter}: {message}")


class MissingArgument(CommandError):
    def __init__(self, parameter: str) -> None:
        self.parameter: str = parameter
        super().__init__(f"missing required argument {parameter!r}")


class TooManyArguments(CommandError): ...


class CheckFailure(CommandError): ...


class NoPrivateMessage(CheckFailure):
    def __init__(self) -> None:
        super().__init__("this command can only be used in a server")


class NotOwner(CheckFailure):
    def __init__(self) -> None:
        super().__init__("only the bot's owners can use this command")


class MissingPermissions(CheckFailure):
    def __init__(self, missing: Permissions) -> None:
        self.missing: Permissions = missing
        names = ", ".join(
            permission.name or str(permission.value) for permission in Permissions if permission in missing
        )
        super().__init__(f"missing permissions: {names}")


class CommandOnCooldown(CheckFailure):
    def __init__(self, retry_after: float) -> None:
        self.retry_after: float = retry_after
        super().__init__(f"on cooldown, try again in {retry_after:.1f}s")


class CommandInvokeError(CommandError):
    """The command body raised. The original exception is ``__cause__`` and ``original``."""

    def __init__(self, original: BaseException) -> None:
        self.original: BaseException = original
        super().__init__(f"{type(original).__name__}: {original}")
