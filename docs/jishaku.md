# Jishaku

`luna.jishaku` is a port of [Jishaku](https://github.com/scarletcafe/jishaku) built on Luna's own
commands, cache and REST client. It adds a `jsk` command group for debugging a running bot:
evaluate Python, run shell commands, reload extensions, run commands as someone else, and trace
permissions.

Only the bot's owners (`Bot.owner_ids`, read from the application unless you pass `owner_ids=`)
can use it. Anyone else gets no reply, so the group can't be found by guessing. Every
subcommand is a prefix command, which means the bot needs a `prefix=` (or `mention_prefix`)
and the `MESSAGE_CONTENT` intent.

## Turning it on and off

```python
from luna import Bot
from luna.jishaku import Feature, JishakuConfig

bot = Bot(token, prefix="!", jishaku=True)

bot = Bot(token, prefix="!", jishaku=JishakuConfig(
    name="dev",
    aliases=(),
    disabled=frozenset({Feature.SHELL}),
))
```

At runtime, from code:

```python
await bot.enable_jishaku()                       # or enable_jishaku(JishakuConfig(...)) to reconfigure
await bot.disable_jishaku()
bot.jishaku                                      # the loaded cog, or None
```

It also works as an extension, so `await bot.load_extension("luna.jishaku")` and
`unload_extension` work the same way. Loaded like that, or through `enable_jishaku()` with no
config, it reads its settings from the environment:

| Variable | Effect |
| --- | --- |
| `LUNA_JISHAKU_DISABLE` | Comma-separated features to start disabled, e.g. `shell,python`. |
| `LUNA_JISHAKU_RETAIN` | `1` keeps `jsk py` variables between runs. |
| `LUNA_JISHAKU_NO_UNDERSCORE` | `1` injects `ctx`, `bot`... instead of `_ctx`, `_bot`... |
| `LUNA_JISHAKU_SHELL_TIMEOUT` | Seconds before `jsk sh` kills a command (default 120). |

## Features

Subcommands come in groups that can be switched off without unloading the rest:
`jsk disable shell`, `jsk enable shell`, and `jsk features` lists them. The root commands
(`jsk`, `features`, `enable`, `disable`, `tasks`, `cancel`) always stay on.

| Feature | Commands |
| --- | --- |
| `python` | `py`, `pyi`, `dis`, `ast`, `retain` |
| `shell` | `sh`, `git`, `pip` |
| `extensions` | `load`, `unload`, `reload` (`~` for all), `sync`, `shutdown` |
| `invocation` | `exec`, `sudo`, `repeat`, `debug` |
| `filesystem` | `cat` (`path#L10-20` for a range), `source` |
| `network` | `curl`, `rtt` |
| `guild` | `permtrace` |

## Python

`jsk py` runs code as the body of an async function, so `await`, `return` and `yield` work. The
trailing expression is the result. Each `yield` sends a result straight away.

```text
!jsk py await _bot.rest.get_current_user()
!jsk py
for guild_id in (1, 2):
    yield _cache.guild(guild_id)
```

The code sees `_ctx`, `_bot`, `_author`, `_member`, `_message`, `_channel_id`, `_guild_id`,
`_rest` and `_cache`, plus `asyncio`, `luna`, and `_`, the last result. Strings are sent as text,
`Embed` and `File` results as themselves, and anything else as its `repr`. Output too long for one
message is attached as a file. Mentions are always off. With `jsk retain on`, names assigned at
the top level stay around for the next run.

`jsk pyi` describes each result (type, origin, signature, length, MRO) instead of showing it.
`jsk dis` and `jsk ast` show the bytecode and syntax tree without running anything.

## Shell

`jsk sh` runs a command through PowerShell on Windows and `$SHELL` elsewhere. Output is shown as
it arrives, by editing the message about once a second. `jsk git ...` and `jsk pip ...` are
shortcuts; `pip` runs against the bot's own interpreter. `jsk tasks` lists running jsk commands
and `jsk cancel` stops the newest one (or `jsk cancel 3`, or `jsk cancel ~` for all), which also
kills its process.

## Invocation

```text
!jsk exec @someone #channel ban @spammer
!jsk sudo @someone ban @spammer      # skips checks and cooldowns
!jsk repeat 3 ping
!jsk debug ping                      # times the command and shows any error in full
```

`exec` sends a copy of your message, with its author and channel replaced, through the bot's
normal pipeline, so checks, cooldowns and error handlers all apply. The user and channel have
to be mentions, so a bare ID is read as part of the command.

## Permissions

`jsk permtrace #channel @member` (or roles, or a mix; it defaults to you) walks Discord's
permission order: @everyone and role permissions, server owner and Administrator, then the
@everyone, role and member overwrites. For each permission it shows the step that decided it.
It reads from the cache, so the guild, its roles and the channel need to be cached.
