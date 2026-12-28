from __future__ import annotations

import traceback

from luna.commands import Context
from luna.commands.context import BotLike
from luna.models import AllowedMentions, Message
from luna.rest import File

__all__ = ("codeblock", "format_exception", "send_text")

_MESSAGE_LIMIT = 2000
_ZWSP = "\u200b"


def escape(text: str) -> str:
    """Breaks up backtick fences so output cannot close the code block it is shown in."""
    return text.replace("```", f"`{_ZWSP}`{_ZWSP}`")


def codeblock(text: str, lang: str = "") -> str:
    return f"```{lang}\n{escape(text)}\n```"


def fits(text: str, lang: str = "") -> bool:
    return len(codeblock(text, lang)) <= _MESSAGE_LIMIT


def tail(text: str, lang: str = "", *, header: str = "") -> str:
    """The end of ``text`` in a code block small enough for one message, for live output."""
    budget = _MESSAGE_LIMIT - len(header) - len(lang) - 16
    if len(text) > budget:
        text = "..." + text[-(budget - 3) :]
    return header + codeblock(text, lang)


def format_exception(error: BaseException) -> str:
    return "".join(traceback.format_exception(type(error), error, error.__traceback__))


async def send_text(
    ctx: Context[BotLike], text: str, *, lang: str = "", filename: str = "output.txt", header: str = ""
) -> Message:
    """Sends ``text`` in a code block, or as an attached file when it is too long for one message.

    Mentions are off: the text may be anything an owner's code or shell printed.
    """
    no_mentions = AllowedMentions.none()
    if not text.strip():
        return await ctx.send(f"{header}*(no output)*", allowed_mentions=no_mentions)
    if len(header) + len(codeblock(text, lang)) <= _MESSAGE_LIMIT:
        return await ctx.send(header + codeblock(text, lang), allowed_mentions=no_mentions)

    note = f"{header}{len(text):,} characters, attached as `{filename}`"
    return await ctx.send(note, files=[File(filename, text.encode())], allowed_mentions=no_mentions)
