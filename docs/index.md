# Luna

Luna is a typed Discord library for large bots. Python defines the bot; the gateway, REST rate
limiting, cache, and snapshots run in Rust.

## Guides

- [Quickstart](quickstart.md): install Luna and start a bot.
- [Database](database.md): models, queries and relations over SQLite, Postgres, Scylla or JSON.
- [Discord API coverage](coverage.md): compare typed REST wrappers with the documented HTTP API.
- [Discord API reference mirror](https://github.com/discord/discord-api-docs): the source snapshot used
  for coverage is published in the <a href="/_static/SOURCE.md">local source mirror</a>.

```{toctree}
:maxdepth: 1

quickstart
database
coverage
```

The mirrored API reference is maintained by Discord and licensed under CC BY-SA 4.0. See the included
license and source revision in the mirror.
