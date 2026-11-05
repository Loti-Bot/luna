"""Code shown in docs/rate-limits.md; tests/test_docs_snippets.py checks it."""

from __future__ import annotations

import logging

import msgspec

from luna.errors import RequestsHalted
from luna.models import MemberEditPayload, MessagePayload
from luna.rest import HTTPClient, Route

log = logging.getLogger(__name__)


async def reset_nick(rest: HTTPClient, guild_id: int, user_id: int) -> None:
    # [docs:payload]
    # An unset field is left out of the body; None clears the value on Discord's side.
    _ = await rest.edit_member(guild_id, user_id, MemberEditPayload(nick=None), reason="reset nickname")
    # [/docs:payload]


# [docs:raw]
class Content(msgspec.Struct):
    content: str


async def message_text(rest: HTTPClient, channel_id: int, message_id: int) -> str:
    # Route.of percent-encodes every parameter, so user input can't point the request elsewhere.
    route = Route.of(
        "GET", "/channels/{channel_id}/messages/{message_id}", channel_id=channel_id, message_id=message_id
    )
    return msgspec.json.decode(await rest.raw(route), type=Content).content


# [/docs:raw]


async def as_user(rest: HTTPClient, access_token: str) -> str:
    # [docs:oauth2]
    me = await rest.oauth2(access_token).get_current_user()  # the user's token, not the bot's
    # [/docs:oauth2]
    return me.username


# [docs:halted]
async def announce(rest: HTTPClient, channel_id: int, text: str) -> bool:
    try:
        _ = await rest.send_message(channel_id, MessagePayload(content=text))
    except RequestsHalted:
        # Too many 401/403/429 responses in the last 10 minutes; nothing is sent until the window drains.
        stats = rest.stats()
        log.warning("halted at %d of %d invalid requests", stats.invalid_total, stats.invalid_limit)
        return False
    return True


# [/docs:halted]
