# Testing your bot

`luna.testing` runs your real bot class with no Discord connection. You inject a message or an
interaction, it goes through prefix parsing, global and command checks, cogs, views and listeners
exactly as in production, and you get back typed records of everything the bot sent.

Only the network is fake. REST requests go to a small HTTP server on `127.0.0.1` that answers the
way Discord does, so payloads are encoded and sent by the same client your bot uses in
production. Gateway events are handed straight to the bot.

## A worked example

Here is a bot with one cog: a hybrid `buy` command with autocomplete and an owner-only command.

```python
# shop.py
from luna import Bot
from luna.commands import Choice, Cog, Context, command, hybrid_command, is_owner
from luna.runtime.config import RestConfig

FRUIT = ["apple", "apricot", "banana"]


class Store(Cog["Shop"]):
    @hybrid_command(description="Buy some fruit")
    async def buy(self, ctx: Context["Shop"], item: str, amount: int = 1) -> None:
        await ctx.send(f"{amount} x {item}", ephemeral=True)

    @buy.autocomplete("item")
    async def _fruit(self, ctx: Context["Shop"], current: str) -> list[Choice]:
        return [Choice(f, f) for f in FRUIT if f.startswith(current)]

    @is_owner()
    @command()
    async def shutdown(self, ctx: Context["Shop"]) -> None:
        await ctx.send("bye")


class Shop(Bot):
    def __init__(self, token: str, *, rest: RestConfig | None = None) -> None:
        super().__init__(token, prefix="!", rest=rest)

    async def setup_hook(self) -> None:
        await self.add_cog(Store())
```

The only requirement is that the bot's `RestConfig` can be passed in. `BotHarness` takes a
function that builds the bot from the `RestConfig` pointing at the fake:

```python
# test_shop.py
import asyncio

from luna.testing import BotHarness, InteractionReply
from shop import Shop


def make(rest):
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
```

Entering the harness calls `Bot.prepare()`, so `setup_hook`, extensions and cogs load as they do
in production. The fake application is owned by `h.factory.owner`, which is how `is_owner()`
passes in the last line. Leaving it closes the bot.

## What you get back

Every injecting method (`send`, `slash`, `autocomplete`, `click`, `inject`, `dispatch`) waits for
the bot to finish, including listener tasks and any tasks they start, then returns an `Outcome`:

| Attribute | Contents |
| --- | --- |
| `records` | Every request, in order. |
| `texts` | The text of every message sent, responded with, followed up or edited in. |
| `messages` | `SentMessage` records: channel messages, with `channel_id` and `reply_to`. |
| `reply` | The `InteractionReply`, the one initial response. Fails if there was none. |
| `choices` | The autocomplete choices from `reply`. |
| `followups`, `edits` | `Followup`, `MessageEdit` and `ResponseEdit` records. |
| `errors` | Exceptions the bot logged, when the harness is not strict. |

Message records keep the decoded `MessagePayload` in `body`, with `content`, `embeds`,
`components`, `ephemeral` and `custom_ids()` as shortcuts. `custom_ids()` feeds straight into
`click`:

```python
shown = await h.send("!counter")
clicked = await h.click(shown.messages[0].custom_ids()[0])
assert clicked.reply.type == InteractionReply.UPDATE_MESSAGE
```

Luna logs exceptions from commands and listeners instead of raising them, so a broken command
would otherwise pass a test silently. The harness is strict by default: if the bot logs an
exception while handling an event, the call raises `UnhandledError` with the original as its
cause. Pass `strict=False` to inspect `Outcome.errors` yourself.

## Building events and models

`h.factory` (or your own `luna.testing.Factory()`) builds users, members, guilds, channels,
messages and interactions with fixed defaults: one guild, one text channel, an `author`, an
`owner` and the bot user. Ids come from a counter, so they are the same on every run. Override
what matters with keywords, or `msgspec.structs.replace` anything else.

```python
f = h.factory
mod = f.user("mod")
await h.slash("ban", {"days": 1}, author=mod, permissions=Permissions.BAN_MEMBERS)
await h.send("!help", dm=True)
await h.inject(f.message("!ping", mentions=[mod]))
await h.inject(f.slash("tag edit", {"name": "rules"}))       # subcommands by path
await h.click("Tickets.close", values=["spam"])                # select menus with values
```

Slash option types follow the Python value (`str`, `int`, `float`, `bool`). For user, channel or
role options, pass the id and a `Resolved` to `f.slash(..., resolved=...)`.

## Routes the fake does not model

Sending, editing and responding are modelled. Any other request is recorded as an
`OtherRequest`; `GET`s answer 404 and everything else 204. To give a route a real answer:

```python
h.discord.stub("GET", "/guilds/500000000000000001", my_guild)  # a model or raw JSON bytes
```

## With pytest

Installing Luna registers a pytest plugin with three fixtures. Override `luna_make_bot` in your
`conftest.py` and use `luna_harness`:

```python
# conftest.py
import pytest
from shop import Shop


@pytest.fixture
def luna_make_bot():
    return lambda rest: Shop("token", rest=rest)
```

```python
# test_shop.py
async def test_buy(luna_harness) -> None:   # with pytest-asyncio or anyio
    async with luna_harness as h:
        assert (await h.send("!buy apple")).texts == ["1 x apple"]
```

The fixtures are synchronous, so they work with any async test plugin, or none: wrap the body in
`asyncio.run` as in the worked example. `luna_factory` gives a fresh `Factory` per test.

## Without a bot

For code that takes a `BotLike` rather than a `Bot`, such as a view or a context you build by
hand, `luna.testing.FakeBot` is a minimal stand-in with a REST client, a cache and fixed ids, and
`FakeDiscord(handler)` is the bare loopback server that `BotHarness` builds on.
