from __future__ import annotations

import asyncio
import importlib.metadata
from collections.abc import Callable, Coroutine
from typing import override

import pytest

from luna import Bot
from luna.commands import CheckFailure, Choice, Cog, CommandError, Context, command, hybrid_command, is_owner
from luna.events import MessageCreate
from luna.runtime.config import RestConfig
from luna.testing import (
    APPLICATION_ID,
    CHANNEL_ID,
    BotHarness,
    Factory,
    InteractionReply,
    OtherRequest,
    UnhandledError,
)
from luna.views import ButtonStyle, ComponentContext, View, button

FRUIT = ["apple", "apricot", "banana"]


class Counter(View["Shop"]):
    @button("+1", style=ButtonStyle.PRIMARY, custom_id="counter:{n}")
    async def bump(self, ctx: ComponentContext[Shop]) -> None:
        count = int(ctx.params["n"]) + 1
        _ = await ctx.interaction.update_message(f"count: {count}", components=self.rows(n=count))


class Store(Cog["Shop"]):
    def __init__(self) -> None:
        self.errors: list[CommandError] = []

    @override
    async def cog_command_error(self, ctx: Context[Shop], error: CommandError) -> bool:
        del ctx
        self.errors.append(error)
        return False  # fall through to Bot.on_command_error, which tells the user

    @command()
    async def ping(self, ctx: Context[Shop]) -> None:
        _ = await ctx.reply("pong")

    @hybrid_command(description="Buy some fruit")
    async def buy(self, ctx: Context[Shop], item: str, amount: int = 1) -> None:
        _ = await ctx.send(f"{amount} x {item}", ephemeral=True)

    @buy.autocomplete("item")
    async def _fruit(self, ctx: Context[Shop], current: str) -> list[Choice]:
        del ctx
        return [Choice(fruit, fruit) for fruit in FRUIT if fruit.startswith(current)]

    @command()
    async def counter(self, ctx: Context[Shop]) -> None:
        _ = await ctx.send("count: 0", components=Counter().rows(n=0))

    @is_owner()
    @command()
    async def shutdown(self, ctx: Context[Shop]) -> None:
        _ = await ctx.send("bye")

    @command()
    async def explode(self, ctx: Context[Shop]) -> None:
        del ctx
        raise RuntimeError("boom")


class Shop(Bot):
    def __init__(self, rest: RestConfig) -> None:
        super().__init__("token", prefix="!", rest=rest)
        self.store: Store = Store()

    @override
    async def setup_hook(self) -> None:
        await self.add_cog(self.store)


def make_shop(rest: RestConfig) -> Shop:
    shop = Shop(rest)
    # Not in setup_hook: add_view takes View[Self], which a View[Shop] does not satisfy inside Shop.
    shop.add_view(Counter())
    return shop


def run(test: Callable[[BotHarness[Shop]], Coroutine[None, None, None]], *, strict: bool = True) -> None:
    async def main() -> None:
        async with BotHarness(make_shop, strict=strict) as harness:
            await test(harness)

    asyncio.run(main())


def test_prefix_command_replies_to_the_message() -> None:
    async def body(harness: BotHarness[Shop]) -> None:
        outcome = await harness.send("!ping")
        assert outcome.texts == ["pong"]
        (sent,) = outcome.messages
        assert sent.channel_id == CHANNEL_ID
        assert sent.reply_to is not None
        assert (await harness.send("no prefix here")).records == ()

    run(body)


def test_hybrid_command_runs_as_slash_and_prefix() -> None:
    async def body(harness: BotHarness[Shop]) -> None:
        slash = await harness.slash("buy", {"item": "apple", "amount": 3})
        assert slash.reply.type == InteractionReply.MESSAGE
        assert slash.reply.content == "3 x apple"
        assert slash.reply.ephemeral
        # Ephemeral does not apply to a prefix command.
        prefix = await harness.send("!buy banana")
        assert [(message.content, message.ephemeral) for message in prefix.messages] == [("1 x banana", False)]

    run(body)


def test_autocomplete_offers_matching_choices() -> None:
    async def body(harness: BotHarness[Shop]) -> None:
        outcome = await harness.autocomplete("buy", "item", "ap")
        assert outcome.reply.type == InteractionReply.AUTOCOMPLETE_RESULT
        assert [choice.value for choice in outcome.choices] == ["apple", "apricot"]

    run(body)


def test_button_view_routes_clicks_and_edits_the_message() -> None:
    async def body(harness: BotHarness[Shop]) -> None:
        shown = await harness.send("!counter")
        (custom_id,) = shown.messages[0].custom_ids()
        assert custom_id == "counter:0"
        clicked = await harness.click(custom_id)
        assert clicked.reply.type == InteractionReply.UPDATE_MESSAGE
        assert clicked.texts == ["count: 1"]
        assert clicked.reply.custom_ids() == ["counter:1"]

    run(body)


def test_check_failure_reaches_the_error_handler_and_owner_passes() -> None:
    async def body(harness: BotHarness[Shop]) -> None:
        denied = await harness.send("!shutdown")
        assert [type(error).__name__ for error in harness.bot.store.errors] == ["NotOwner"]
        assert isinstance(harness.bot.store.errors[0], CheckFailure)
        assert len(denied.messages) == 1
        assert denied.texts != ["bye"]
        allowed = await harness.send("!shutdown", author=harness.factory.owner)
        assert allowed.texts == ["bye"]

    run(body)


def test_strict_harness_fails_on_swallowed_exceptions() -> None:
    async def strict(harness: BotHarness[Shop]) -> None:
        with pytest.raises(UnhandledError, match="boom") as raised:
            _ = await harness.send("!explode")
        assert isinstance(raised.value.__cause__, RuntimeError)

    async def lenient(harness: BotHarness[Shop]) -> None:
        outcome = await harness.send("!explode")
        assert [str(error) for error in outcome.errors] == ["boom"]

    run(strict)
    run(lenient, strict=False)


def test_listeners_and_their_tasks_finish_before_the_outcome() -> None:
    async def body(harness: BotHarness[Shop]) -> None:
        async def on_message(event: MessageCreate) -> None:
            await asyncio.sleep(0.01)
            _ = await event.channel.send(f"heard {event.content}")

        _ = harness.bot.listen(MessageCreate)(on_message)
        assert (await harness.send("hello")).texts == ["heard hello"]

    run(body)


def test_unmodelled_requests_are_recorded_and_stubs_answer() -> None:
    async def body(harness: BotHarness[Shop]) -> None:
        harness.discord.stub("GET", f"/channels/{CHANNEL_ID}", b'{"id": "1", "type": 0}')
        channel = await harness.bot.rest.get_channel(CHANNEL_ID)
        assert channel.id == 1
        assert harness.records[-1] == OtherRequest("GET", f"/channels/{CHANNEL_ID}", b"")

    run(body)


def test_factories_build_consistent_models() -> None:
    factory = Factory()
    dm = factory.message("hi", dm=True)
    assert dm.guild_id is None
    assert dm.member is None
    guild = factory.message("hi")
    assert guild.member is not None
    assert guild.member.user == factory.author
    slash = factory.slash("tag edit", {"name": "x", "flag": True})
    assert slash.data is not None
    assert slash.data.name == "tag"
    (sub,) = slash.data.options
    assert (sub.name, [(option.name, option.type) for option in sub.options]) == ("edit", [("name", 3), ("flag", 5)])
    assert slash.application_id == APPLICATION_ID
    assert slash.author == factory.author
    assert factory.user().id != factory.user().id
    assert Factory().snowflake() == Factory().snowflake()


def test_pytest_plugin_is_registered(luna_harness: BotHarness[Bot]) -> None:
    plugins = {entry_point.name: entry_point.value for entry_point in importlib.metadata.entry_points(group="pytest11")}
    assert plugins.get("luna") == "luna.testing.pytest_plugin"

    async def main() -> None:
        async with luna_harness as harness:

            @harness.bot.command()
            async def hi(ctx: Context[Bot]) -> None:
                _ = await ctx.send("hello")

            assert (await harness.send("!hi")).texts == ["hello"]

    asyncio.run(main())
