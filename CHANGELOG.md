# Changelog

All notable changes to Luna are recorded here. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/) and the project uses
[Semantic Versioning](https://semver.org/spec/v2.0.0.html). The version lives in the
`[workspace.package]` table of `Cargo.toml`; the Python package and `luna.__version__` read it
from there. Before tagging `vX.Y.Z`, move the Unreleased entries under a `## [X.Y.Z] - date`
heading: the release workflow refuses a tag without a matching section.

## [Unreleased]

Nothing has been published yet. The first release will be 0.1.0.

### Added

- `Message.message_snapshots`: the forwarded message a forward carries, as `MessageSnapshot` and
  `ForwardedMessage`. A forward's own `content` is empty, so this is where its text and files are.
- `AuditLogEntryInfo.status`: the status a voice channel was given.
- `bot.rest.rewrite`: a function given each request's route and encoded JSON body as it is about to be
  sent, returning the body to send. A bot can change what it says in one place, such as wording every
  message in the reader's language.
- Slash command localization: set `bot.tree.localize` to a function giving a description's or a choice's
  wording per Discord locale, and syncing uploads it as `description_localizations` and
  `name_localizations`. Names stay as written. A language that would push a command past Discord's 8000
  characters is left out of that command with a warning, since Discord refuses the whole upload otherwise.
- Voice receive: `client.listen()` returns a listener that gives each allowed member's speech as
  16 kHz mono utterances. Nobody is heard until `listener.allow(...)` names them, and audio from
  anyone else is dropped before it is decoded.
- Release workflow: Python 3.13 stable-ABI (abi3) wheels for manylinux and musllinux (x86_64, aarch64), macOS
  (x86_64, arm64) and Windows x64, plus an sdist, each installed and imported before a tag
  is published to PyPI through trusted publishing.
- `luna.__version__` read from the installed distribution, which takes its version from Cargo.
- Benchmarks against other Discord libraries, with a fake gateway and REST server (`bench/`).
- Cluster mesh: nodes on separate hosts link over mutual TLS with a framed handshake, and the
  supervisor places shards across them (`luna.cluster.mesh`, `luna-node`).
- Gateway event filtering and per-event counts in the Rust core, so unwanted dispatches are
  dropped before reaching Python.
- Autocomplete improvements for application commands.
- Jishaku-style debugging cog built into Luna (`luna.jishaku`).
- Persistent views: component callbacks that survive restarts.
- Task scheduling, including tasks that run at a given datetime (`luna.tasks`).
- Database layer with a Prisma-like model API over memory, JSON, SQLite, Postgres and Scylla
  backends, backed by the `luna-db` Rust crate (`luna.database`).
- REST routes for every endpoint in the Discord API documentation, with a coverage report
  checked against the upstream docs and published on Read the Docs.
- Foundation: typed Python API (`Bot`, commands, events, models, metrics, cluster supervisor)
  over a Rust core with REST rate limiting, Cloudflare ban protection, gateway shards, cache
  and snapshots, exposed through PyO3 as `luna._native`.

[Unreleased]: https://github.com/Loti-Bot/luna/commits/main
