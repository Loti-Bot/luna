# Testing your bot

`luna.testing` runs your real bot class with no Discord connection. You inject a message or an
interaction, it goes through prefix parsing, global and command checks, cogs, views and listeners
exactly as in production, and you get back typed records of everything the bot sent.

Only the network is fake. REST requests go to a small HTTP server on `127.0.0.1` that answers the
way Discord does, so payloads are encoded and sent by the same client your bot uses in
production. Gateway events are handed straight to the bot.

## A worked example

Here is a bot with one cog: a hybrid `buy` command with autocomplete and an owner-only command.

```{literalinclude} snippets/shop.py
:language: python
:caption: shop.py
:start-after: "# [docs:shop]"
:end-before: "# [/docs:shop]"
```

The only requirement is that the bot's `RestConfig` can be passed in. `BotHarness` takes a
function that builds the bot from the `RestConfig` pointing at the fake:

```{literalinclude} snippets/testing.py
:language: python
:caption: test_shop.py (imports BotHarness from luna.testing and Shop from shop)
:start-after: "# [docs:test-shop]"
:end-before: "# [/docs:test-shop]"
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

```{literalinclude} snippets/testing.py
:language: python
:start-after: "# [docs:click]"
:end-before: "# [/docs:click]"
:dedent: 4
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

```{literalinclude} snippets/testing.py
:language: python
:start-after: "# [docs:factory]"
:end-before: "# [/docs:factory]"
:dedent: 4
```

Slash option types follow the Python value (`str`, `int`, `float`, `bool`). For user, channel or
role options, pass the id and a `Resolved` to `f.slash(..., resolved=...)`.

## Routes the fake does not model

Sending, editing and responding are modelled. Any other request is recorded as an
`OtherRequest`; `GET`s answer 404 and everything else 204. To give a route a real answer:

```{literalinclude} snippets/testing.py
:language: python
:start-after: "# [docs:stub]"
:end-before: "# [/docs:stub]"
:dedent: 4
```

## With pytest

Installing Luna registers a pytest plugin with three fixtures. Override `luna_make_bot` in your
`conftest.py` and use `luna_harness`:

```{literalinclude} snippets/testing.py
:language: python
:caption: conftest.py
:start-after: "# [docs:conftest]"
:end-before: "# [/docs:conftest]"
```

```{literalinclude} snippets/testing.py
:language: python
:caption: test_shop.py
:start-after: "# [docs:pytest-test]"
:end-before: "# [/docs:pytest-test]"
```

The fixtures are synchronous, so they work with any async test plugin, or none: wrap the body in
`asyncio.run` as in the worked example. `luna_factory` gives a fresh `Factory` per test.

## Without a bot

For code that takes a `BotLike` rather than a `Bot`, such as a view or a context you build by
hand, `luna.testing.FakeBot` is a minimal stand-in with a REST client, a cache and fixed ids, and
`FakeDiscord(handler)` is the bare loopback server that `BotHarness` builds on.
