# Quickstart

## Install

Luna currently requires Python 3.13 or newer. From a project using `uv`, install Luna with:

```sh
git clone https://github.com/Loti-Bot/luna.git
cd luna
uv sync
```

## Create a bot

```{literalinclude} snippets/quickstart.py
:language: python
:start-after: "# [docs:bot]"
:end-before: "# [/docs:bot]"
```

Set the token through an environment variable or secret manager in deployed applications rather than
committing it to source control. Enable the intents required by your bot in the Discord Developer
Portal and in `Intents`.

Hybrid commands can be invoked as prefix and application commands from the same definition; see
[Commands](commands.md) for parameters, groups and checks, and [Cogs and extensions](cogs.md) for
splitting a bot into modules. The
[example bot](https://github.com/Loti-Bot/luna/blob/main/examples/bot.py) shows cogs, cache limits,
metrics, snapshots, and event listeners together.
