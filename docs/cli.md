# Command line

Installing Luna adds a `luna` command. It uses only the standard library, so it adds nothing to a
bot's dependencies. Run `luna --help`, or `luna <command> --help`, for every option.

| Command | What it does |
| --- | --- |
| `luna new DIR` | Creates a minimal bot project. |
| `luna doctor` | Checks the install, and with `--online` the token and application. |
| `luna commands diff` | Shows how the bot's application commands differ from Discord's copy. |
| `luna commands sync` | Uploads the scopes that differ. |
| `luna supervisor ...` | The cluster supervisor; same as `luna-supervisor`. |
| `luna node ...` | A node agent for a remote supervisor; same as `luna-node`. |

## Tokens

No command prints the token, so `luna doctor` output is safe to paste into an issue. Commands
that need one read `DISCORD_TOKEN` from the environment. `doctor` also takes `--token-file PATH`.
`doctor` and `commands` take `--env-file .env`, which loads `KEY=VALUE` lines first. Variables
already set in the shell win over the file, the same as `uv run --env-file`.

## `luna new`

```console
$ luna new my-bot
$ cd my-bot
$ cp .env.example .env        # paste the token into .env
$ uv run --env-file .env python bot.py
```

The directory must be empty or missing. It gets:

- `pyproject.toml`, depending on the installed Luna version. `--luna-path ../luna` points it at a
  local checkout instead, as an editable `uv` source.
- `bot.py`, with one cog holding one hybrid command (`/ping` and `!ping`) and a `create_bot()`
  factory, which is what `luna commands` and `luna doctor --bot` load.
- `.env.example` and a `.gitignore` that keeps `.env` out of git.

The project name comes from the directory (`My Bot` becomes `my-bot`); `--name` overrides it.
The templates ship with Luna as package data in `luna/cli/templates`.

## `luna doctor`

Without flags it only checks this machine:

- Python is 3.13 or newer.
- The `luna._native` extension loads, its version matches the Python package, and it is a release
  build. A debug build loads fine but runs several times slower, so it is reported as a warning.
- msgspec is new enough.

`--online` adds three GET requests to Discord. None of them uses a session start.

- `/users/@me`: the token is valid. A 401 stops here, since every other request would fail too.
- `/applications/@me`: the application id, and which privileged intents the Developer Portal
  enables. The limited variants that unverified bots get count as enabled.
- `/gateway/bot`: the recommended shard count, `max_concurrency`, and how many session starts are
  left today. Fewer starts than shards is a warning; none is a failure.

To check the intents the bot asks for against what the portal allows, pass the bot
(`--bot bot:create_bot`) or a raw value (`--intents 3276799`). Requesting a privileged intent the
portal does not enable is a failure, because the gateway would close with 4014.

`--api-url` sends the requests through a REST proxy instead of `https://discord.com/api/v10`.

The exit status is 1 when any check fails, so `luna doctor --online` works as a deploy gate.

## `luna commands`

```console
$ luna commands diff
global: 2 local, 2 on Discord
  + hello
  - old
  ~ ping: description
guild 55: in sync (1 command)
$ luna commands sync
```

`--bot MODULE[:ATTRIBUTE]` says where the bot is; the default is `bot:create_bot`. The attribute
can be a `Bot`, or a function (sync or async) that returns one. Without an attribute, `create_bot`
and then `bot` are tried. A file path works as the module: `--bot src/bot.py:create_bot`. The
module is imported from the current directory.

Both commands run `Bot.prepare()`, which is what a normal start runs before connecting: it reads
the application id and runs `setup_hook`, so commands added by cogs are included. Anything else
`prepare()` starts (metrics sinks, Redis, the cluster mesh) starts too and is closed afterwards;
the gateway is never opened.

`diff` compares with the same payloads and equality `Bot.sync_commands()` uses, so a scope shown
as in sync is one a bot start would leave alone. `+` is a command only the bot has, `-` one only
Discord has (sync deletes it), and `~` one that differs, with the fields that differ. The global
scope is always compared, so commands left over from an older version show up. `--check` makes
`diff` exit 1 when anything differs, for CI.

`sync` calls `Bot.sync_commands()`, which only uploads scopes that differ, keeping restarts clear
of the daily command creation limit. `--guild ID` limits `diff` or `sync` to one guild's commands;
a guild with no local commands is cleared by `sync --guild`.

## `luna supervisor` and `luna node`

Everything after the subcommand goes to the cluster CLIs unchanged:

```console
$ luna supervisor --clusters 4 -- python bot.py
$ luna node --connect supervisor.internal:7400 --capacity 8 -- python bot.py
```

`luna-supervisor` and `luna-node` remain as aliases.
