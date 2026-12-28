"""Tokenises prefix command input. Quotes group words; a backslash escapes the next character."""

from __future__ import annotations

import re

__all__ = ("StringView",)

_QUOTES: dict[str, str] = {'"': '"', "“": "”", "„": "”", "«": "»"}
# ``\s`` matches exactly what ``str.isspace`` accepts, so these agree with the slow path below.
_WHITESPACE = re.compile(r"\s*")
_PLAIN = re.compile(r"[^\s\\]*")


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
        whitespace = _WHITESPACE.match(self.text, self.index)
        if whitespace is not None:
            self.index = whitespace.end()

    def rest(self) -> str:
        self.skip_ws()
        remainder = self.text[self.index :].strip()
        self.index = len(self.text)
        return remainder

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
        if close is None:
            # Most words have no quotes or escapes: slice them out instead of copying characters.
            plain = _PLAIN.match(text, self.index)
            end = plain.end() if plain is not None else self.index
            if end >= len(text) or text[end] != "\\":
                word = text[self.index : end]
                self.index = end
                return word
        else:
            self.index += 1

        characters: list[str] = []
        while self.index < len(text):
            character = text[self.index]
            if character == "\\" and self.index + 1 < len(text):
                characters.append(text[self.index + 1])
                self.index += 2
                continue
            if close is not None and character == close:
                self.index += 1
                return "".join(characters)
            if close is None and character.isspace():
                break
            characters.append(character)
            self.index += 1

        return "".join(characters)
