"""Code shown in docs/testing.md; tests/test_docs_snippets.py runs the shop test and imports the rest."""

from __future__ import annotations

import asyncio
from collections.abc import Callable

import pytest
from docs.snippets.shop import Shop

from luna import Bot
from luna.models import Guild
from luna.models.permissions import Permissions
from luna.runtime.config import RestConfig
from luna.testing import BotHarness, InteractionReply


# [docs:test-shop]
def make(rest: RestConfig) -> Shop:
    return Shop("token", rest=rest)


def test_shop() -> None:
    async def main() -> None:
        async with BotHarness(make) as h:
            # A slash invocation: the reply is the interaction's initial response.
            bought = await h.slash("buy", {"item": "apple", "amount": 3})
            assert bought.reply.content == "3 x apple"
            assert bought.reply.ephemeral

            # The same hybrid command from a message becomes a channel message.
            assert (await h.send("!buy banana")).texts == ["1 x banana"]

            # Autocomplete: the choices the bot offered.
            typed = await h.autocomplete("buy", "item", current="ap")
            assert [c.value for c in typed.choices] == ["apple", "apricot"]

            # A failed check goes to on_command_error, which by default tells the user.
            assert (await h.send("!shutdown")).texts != ["bye"]
            assert (await h.send("!shutdown", author=h.factory.owner)).texts == ["bye"]

    asyncio.run(main())


# [/docs:test-shop]


async def clicking(h: BotHarness[Bot]) -> None:
    # [docs:click]
    shown = await h.send("!counter")
    clicked = await h.click(shown.messages[0].custom_ids()[0])
    assert clicked.reply.type == InteractionReply.UPDATE_MESSAGE
    # [/docs:click]


async def shaping_events(h: BotHarness[Bot]) -> None:
    # [docs:factory]
    f = h.factory
    mod = f.user("mod")
    _ = await h.slash("ban", {"days": 1}, author=mod, permissions=Permissions.BAN_MEMBERS)
    _ = await h.send("!help", dm=True)
    _ = await h.inject(f.message("!ping", mentions=[mod]))
    _ = await h.inject(f.slash("tag edit", {"name": "rules"}))  # subcommands by path
    _ = await h.click("Tickets.close", values=["spam"])  # select menus with values
    # [/docs:factory]


def stubbing(h: BotHarness[Bot], my_guild: Guild) -> None:
    # [docs:stub]
    h.discord.stub("GET", "/guilds/500000000000000001", my_guild)  # a model or raw JSON bytes
    # [/docs:stub]


# [docs:conftest]
@pytest.fixture
def luna_make_bot() -> Callable[[RestConfig], Bot]:
    return lambda rest: Shop("token", rest=rest)


# [/docs:conftest]


# [docs:pytest-test]
async def test_buy(luna_harness: BotHarness[Bot]) -> None:  # with pytest-asyncio or anyio
    async with luna_harness as h:
        assert (await h.send("!buy apple")).texts == ["1 x apple"]


# [/docs:pytest-test]
