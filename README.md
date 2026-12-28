# Luna

[![CI](https://github.com/Loti-Bot/luna/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/Loti-Bot/luna/actions/workflows/ci.yml)
[![Python 3.13+](https://img.shields.io/badge/python-3.13%2B-3776ab)](pyproject.toml)
[![Rust 1.94+](https://img.shields.io/badge/rust-1.94%2B-b7410e)](Cargo.toml)
[![License: MIT](https://img.shields.io/badge/license-MIT-blue)](LICENSE)


A typed Discord library built for large bots. Write your bot in Python, backed by native Rust bindings for the gateway, REST rate limiting, caching, and snapshots.

[Quickstart](docs/quickstart.md) ·
[Documentation](docs/index.md) ·
[Examples](examples) ·
[Changelog](CHANGELOG.md) ·
[Contributing](CONTRIBUTING.md)

## Example

```python
import os

from luna import Bot, Cog, Context, Intents, User
from luna.commands import hybrid_command


class General(Cog[Bot]):
    @hybrid_command(description="Show someone's avatar")
    async def avatar(self, ctx: Context[Bot], user: User | None = None) -> None:
        target = user or ctx.author
        await ctx.send(target.avatar_url())


class MyBot(Bot):
    async def setup_hook(self) -> None:
        await self.add_cog(General())


MyBot(
    os.environ["DISCORD_TOKEN"],
    intents=Intents.default() | Intents.MESSAGE_CONTENT,
    prefix="!",
).run()
```

`!avatar @someone` and `/avatar user:@someone` both work from that one definition.
[`examples/bot.py`](examples/bot.py) provides a bot implementation, while [`examples/mesh`](examples/mesh) provides a distributed bot example
ran across AWS, DigitalOcean and Google Cloud.

## Install

Luna is not yet available on PyPI and must be built from source. You need [uv](https://docs.astral.sh/uv/), Rust
1.94 or newer, a C compiler and CMake; [CONTRIBUTING.md](CONTRIBUTING.md#prerequisites) has the
steps for each system.

```sh
git clone https://github.com/Loti-Bot/luna.git
cd luna
uv sync
```

## Features

| | |
| --- | --- |
| [Commands](docs/commands.md) and [cogs](docs/cogs.md) | Prefix, slash and hybrid commands from one typed function, with autocomplete, groups and checks that fail closed. |
| [Views and components](docs/views.md) | Buttons and selects that keep working after a restart, and Components v2 layouts. |
| [REST](docs/rate-limits.md) | A typed method for every documented endpoint ([coverage](docs/coverage.md)). Sending stops before Discord's Cloudflare ban threshold. |
| [Cache](docs/cache.md) | Size and age limits for each resource, stored as compact Rust structs. |
| [Clustering](docs/clustering.md) | Rolling restarts that lose no events, resharding, autoscaling, and clusters on several servers that talk directly. |
| [Database](docs/database.md) | One model API over SQLite, Postgres, Scylla, JSON and memory. |
| [Tasks](docs/tasks.md) | Recurring loops, and scheduled jobs that survive restarts. |
| [Voice](docs/voice.md) | Playing and receiving audio, with Discord's end-to-end encryption. |
| [Metrics](docs/metrics.md) and [logging](docs/observability.md) | Prometheus, PostHog and OpenTelemetry, plus a watchdog that names the line blocking the event loop. |
| [Testing](docs/testing.md) | Run commands, views and listeners without connecting to Discord. |
| [Command line](docs/cli.md) and [Jishaku](docs/jishaku.md) | Project scaffolding, command sync, live reload and owner-only debugging. |

The public API is fully typed and checked with basedpyright in its strictest mode.

## Repository layout

| Path | Contents |
| --- | --- |
| [`python/luna`](python/luna) | The public Python API. |
| [`crates/luna-core`](crates/luna-core) | Gateway, rate limiting, cache, snapshots, mesh and voice, in pure Rust. |
| [`crates/luna-db`](crates/luna-db) | The storage engine behind `luna.database`, in pure Rust. |
| [`crates/luna-native`](crates/luna-native) | PyO3 bindings, imported as `luna._native`. |
| [`docs`](docs) | Guides and the API reference. |
| [`bench`](bench) | Benchmarks against other Discord libraries. |

## Contributing

`just setup` builds the project and `just check` runs what CI runs. See
[CONTRIBUTING.md](CONTRIBUTING.md) for setup, checks and pull requests, and
[SECURITY.md](SECURITY.md) to report a vulnerability.

## License

[MIT](LICENSE). The patched copy of [songbird](vendor/songbird) is under the
[ISC license](vendor/songbird/LICENSE.md), and the
[Discord API docs mirror](docs/_discord-api-docs) is under
[CC BY-SA 4.0](docs/_discord-api-docs/LICENSE).
