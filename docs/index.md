# Luna

Luna is a typed Discord library for large bots. Python defines the bot; the gateway, REST rate
limiting, cache, and snapshots run in Rust.

New here? Start with the [Quickstart](quickstart.md), then [Commands](commands.md) and
[Cogs and extensions](cogs.md).

## Building a bot

- [Quickstart](quickstart.md): install Luna and start a bot.
- [Commands](commands.md): prefix, slash and hybrid commands, parameters, groups, autocomplete,
  checks and error handling.
- [Cogs and extensions](cogs.md): grouping commands and listeners, and reloading code while the
  bot runs.
- [Views and components](views.md): buttons and selects that survive restarts, and Components v2
  layouts.
- [Loops and scheduled jobs](tasks.md): recurring tasks, and jobs stored until they are due.
- [Database](database.md): models, queries and relations over SQLite, Postgres, Scylla or JSON.
- [Voice](voice.md): joining channels and playing audio.

```{toctree}
:caption: Building a bot
:maxdepth: 1
:hidden:

quickstart
commands
cogs
views
tasks
database
voice
```

## Running at scale

- [Cache](cache.md): per-resource limits, presets and runtime changes.
- [REST and rate limits](rate-limits.md): the typed REST client, and how Luna avoids Discord's
  Cloudflare ban.
- [Clustering, restarts and the mesh](clustering.md): snapshots, zero-downtime restarts,
  resharding, autoscaling, multi-host clusters and cluster-to-cluster requests.
- [Metrics and the loop watchdog](metrics.md): Prometheus, PostHog or your own sink, and finding
  code that blocks the event loop.
- [Logging, errors and metrics](observability.md): see what the Rust core is doing, what each
  exception carries, and the optional OpenTelemetry sink.

```{toctree}
:caption: Running at scale
:maxdepth: 1
:hidden:

cache
rate-limits
clustering
metrics
observability
```

## Tools

- [Testing your bot](testing.md): run commands, views and listeners against fakes, without Discord.
- [Command line](cli.md): `luna new`, `luna doctor`, `luna commands diff|sync` and the supervisor.
- [Development mode](dev-mode.md): reload edited extensions without restarting the bot.
- [Jishaku](jishaku.md): the owner-only `jsk` debugging commands, and how to toggle them.
- [Discord API coverage](coverage.md): compare typed REST wrappers with the documented HTTP API.
- [Discord API reference mirror](https://github.com/discord/discord-api-docs): the source snapshot
  used for coverage is published in the <a href="_static/SOURCE.md">local source mirror</a>.

```{toctree}
:caption: Tools
:maxdepth: 1
:hidden:

testing
cli
dev-mode
jishaku
coverage
```

## Reference

- [API reference](api/index.rst): every public subpackage, generated from the code.

```{toctree}
:caption: Reference
:maxdepth: 1
:hidden:

api/index
```

The mirrored API reference is maintained by Discord and licensed under CC BY-SA 4.0. See the
included license and source revision in the mirror.

Every code example in these pages is included from `docs/snippets/` and checked by
`tests/test_docs_snippets.py`, so an example that stops matching the API fails the test suite.

To build these pages locally the way Read the Docs does (no Rust build needed):

```sh
uv run --no-project --with-requirements docs/requirements.txt python -m sphinx -W -b html docs docs/_build/html
```
