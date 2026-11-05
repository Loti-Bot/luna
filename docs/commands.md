# Commands

Commands are coroutine functions with typed parameters. One definition can be a prefix command
(`!ping`), a slash command (`/ping`) or both, and parameters are parsed and validated the same way
for each. Commands usually live in a [cog](cogs.md); the bot's own `bot.command(...)`,
`bot.hybrid_command(...)` and friends register loose functions.

## Prefix, slash and hybrid

```{literalinclude} snippets/commands.py
:language: python
:start-after: "# [docs:kinds]"
:end-before: "# [/docs:kinds]"
```

| Decorator | `!name` | `/name` |
| --- | --- | --- |
| `@command` | yes | no |
| `@slash_command` | no | yes |
| `@hybrid_command` | yes | yes |
| `@group`, `@hybrid_group` | as above, with subcommands | |

Prefix commands need a `prefix=` on the bot (a string, a list of strings, or an async
function of the bot and the message that returns a list; overriding `Bot.get_prefixes` works
too) and the `MESSAGE_CONTENT` intent. Mentioning the bot also works as a
prefix unless `mention_prefix=False`. Names are case-insensitive unless
`case_insensitive=False`.

`ctx.send` returns the `Message` in every case: a reply to a prefix message, the initial
interaction response, an edit of a deferred response, or a follow-up. Call `await ctx.defer()`
first when a slash command needs more than three seconds. `@everyone` and role mentions are
never pinged unless you pass `allowed_mentions`.

Slash commands are synced when the bot starts, and only uploaded when Discord's copy differs
(`sync_commands=False` turns this off). `guild_ids=[...]` registers a command in those guilds only.

## Parameters

Parameters are plain annotations:

```{literalinclude} snippets/commands.py
:language: python
:start-after: "# [docs:parameters]"
:end-before: "# [/docs:parameters]"
```

- `str`, `int`, `float` and `bool` are read from text or from the slash option.
- `Annotated[T, Option(...)]` adds a description, a different option `name`, `min_value` and
  `max_value`, `min_length` and `max_length`, fixed `choices`, or `channel_types`.
- `Literal[...]` and `Enum` become choices.
- A default makes the parameter optional; `T | None = None` does too.
- Keyword-only parameters (after `*`) take the rest of the line in prefix commands.
- `User`, `Member`, `Role`, `PartialChannel` and `Attachment` resolve from mentions, the cache, or
  the interaction's resolved data.

### Custom converters

Subclass `Converter[T]` and put an instance in `Annotated`. Raise `BadArgument` to reject
the input; the user sees the message.

```{literalinclude} snippets/commands.py
:language: python
:start-after: "# [docs:converter]"
:end-before: "# [/docs:converter]"
```

## Groups

```{literalinclude} snippets/commands.py
:language: python
:start-after: "# [docs:groups]"
:end-before: "# [/docs:groups]"
```

`group.command(...)` and `group.group(...)` inherit whether the group is prefix, slash or both.
Discord allows two levels below a slash command (`/settings welcome channel`). A group's slash
permissions come from what every subcommand needs: if each one requires `MANAGE_GUILD`, the
whole group is hidden from members without it.

## Autocomplete

```{literalinclude} snippets/commands.py
:language: python
:start-after: "# [docs:autocomplete]"
:end-before: "# [/docs:autocomplete]"
```

`@command.autocomplete("param")` registers a completer for the Python parameter `param`. It
is called as `(self, ctx, current)` in a cog, or `(ctx, current)` outside one, and Luna sends
the first 25 choices. Completers run before any checks, so return nothing the caller
shouldn't see.

## Checks and cooldowns

```{literalinclude} snippets/commands.py
:language: python
:start-after: "# [docs:checks]"
:end-before: "# [/docs:checks]"
```

Check decorators go above the command decorator.

- `has_permissions(...)` never passes in DMs. For prefix commands it computes the author's
  permissions from cached roles and overwrites (in Rust); if those aren't cached, the author has
  no permissions. On a slash command it also sets `default_member_permissions`, so Discord hides
  the command from members without them.
- `bot_has_permissions(...)` checks the bot's own permissions the same way.
- `is_owner()` admits only `bot.owner_ids`. Pass `Bot(owner_ids=[...])`, or leave it out to use
  the application's owner or accepted team members. Assign `bot.owner_ids` to change it live.
- `guild_only()` rejects DMs.
- `cooldown(rate, per, bucket)` allows `rate` uses every `per` seconds per user, channel, guild
  or globally (`BucketType`).
- `check(predicate)` runs any function of the context that returns `bool` (or awaits to one).
- `Cog.cog_check` runs before every command in the cog, and `bot.add_check(predicate)` before
  every command at all.

A failed check raises a `CheckFailure` subclass (`MissingPermissions`, `NotOwner`,
`NoPrivateMessage`, `CommandOnCooldown`), which goes to the error handlers below.

## Errors

```{literalinclude} snippets/commands.py
:language: python
:start-after: "# [docs:errors]"
:end-before: "# [/docs:errors]"
```

An error goes to the first handler that takes it:

1. the command's own `@cmd.error` handler, for commands defined outside a cog (it is called as
   `(ctx, error)`);
2. the cog's `cog_command_error`, which returns `True` when it handled the error;
3. `Bot.on_command_error`. By default it logs exceptions raised by the command body
   (`CommandInvokeError`, with the original as `.original`) and sends the message of any other
   error to the user, ephemeral where possible.

Parsing errors are `BadArgument`, `MissingArgument` and `TooManyArguments`; an unknown prefix
command is silently ignored.
