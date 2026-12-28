from __future__ import annotations

from dataclasses import dataclass

__all__ = ("File", "Param", "Route")

type Param = int | str


@dataclass(frozen=True, slots=True)
class Route:
    """A request target. ``template`` uses ``{name}`` placeholders filled from ``params``.

    Parameter values are percent-encoded in Rust, so user input such as emoji names or
    search terms cannot change which endpoint is called.
    """

    method: str
    template: str
    params: tuple[tuple[str, str], ...] = ()

    @classmethod
    def of(cls, method: str, template: str, **params: Param) -> Route:
        return cls(method, template, tuple((name, str(value)) for name, value in params.items()))


@dataclass(frozen=True, slots=True)
class File:
    filename: str
    data: bytes
    content_type: str | None = None
