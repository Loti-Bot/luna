"""Tokenises prefix command input. Quotes group words; a backslash escapes the next character."""

from __future__ import annotations

__all__ = ("StringView",)

_QUOTES: dict[str, str] = {'"': '"', "“": "”", "„": "”", "«": "»"}


class StringView:
    __slots__: tuple[str, ...] = ("index", "text")

    text: str
    index: int

    def __init__(self, text: str) -> None:
        self.text = text
        self.index = 0

    @property
    def eof(self) -> bool:
        self.skip_ws()
        return self.index >= len(self.text)

    def skip_ws(self) -> None:
        while self.index < len(self.text) and self.text[self.index].isspace():
            self.index += 1

    def rest(self) -> str:
        self.skip_ws()
        out = self.text[self.index :].strip()
        self.index = len(self.text)
        return out

    def peek_word(self) -> str | None:
        start = self.index
        word = self.get_word()
        self.index = start
        return word

    def get_word(self) -> str | None:
        """Next token, unquoted. Returns ``None`` at the end of input."""
        self.skip_ws()
        if self.index >= len(self.text):
            return None
        text = self.text
        close = _QUOTES.get(text[self.index])
        if close is not None:
            self.index += 1
        out: list[str] = []
        while self.index < len(text):
            ch = text[self.index]
            if ch == "\\" and self.index + 1 < len(text):
                out.append(text[self.index + 1])
                self.index += 2
                continue
            if close is not None and ch == close:
                self.index += 1
                return "".join(out)
            if close is None and ch.isspace():
                break
            out.append(ch)
            self.index += 1
        return "".join(out)
