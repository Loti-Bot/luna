# Luna

Luna is a typed Discord library for large bots. Python defines the bot; the gateway, REST rate
limiting, cache, and snapshots run in Rust.

## Guides

- [Quickstart](quickstart.md): install Luna and start a bot.
- [Database](database.md): models, queries and relations over SQLite, Postgres, Scylla or JSON.
- [Logging, errors and metrics](observability.md): see what the Rust core is doing, and what each exception carries.
- [Command line](cli.md): `luna new`, `luna doctor`, `luna commands diff|sync` and the supervisor.
- [Jishaku](jishaku.md): the owner-only `jsk` debugging commands, and how to toggle them.
- [Development mode](dev-mode.md): reload edited extensions without restarting the bot.
- [Discord API coverage](coverage.md): compare typed REST wrappers with the documented HTTP API.
- [Discord API reference mirror](https://github.com/discord/discord-api-docs): the source snapshot used
  for coverage is published in the <a href="/_static/SOURCE.md">local source mirror</a>.

```{toctree}
:maxdepth: 1

quickstart
database
observability
cli
jishaku
testing
dev-mode
coverage
```

The mirrored API reference is maintained by Discord and licensed under CC BY-SA 4.0. See the included
license and source revision in the mirror.
