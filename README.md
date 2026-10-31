# Luna

A typed Discord library for large bots. You write Python; the gateway, REST rate limiting,
cache and snapshots run in Rust.

```python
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

MyBot(token, intents=Intents.default() | Intents.MESSAGE_CONTENT, prefix="!").run()
```

`!avatar @someone` and `/avatar user:@someone` both work from that one definition.
A fuller example is in [`examples/bot.py`](examples/bot.py).

## Layout

| Path | What it is |
| --- | --- |
| `crates/luna-core` | Pure Rust: rate limiting, shards, cache, snapshots, Redis coordination. No Python dependency; tested on its own. |
| `crates/luna-native` | PyO3 bindings, imported as `luna._native`. |
| `python/luna` | The typed public API: `Bot`, commands, events, models, metrics, cluster supervisor. |

## Rate limits and the Cloudflare ban

Discord bans an IP for a while after **10,000 responses with status 401, 403 or 429 in 10
minutes**; 429s with `X-RateLimit-Scope: shared` are exempt
([docs](https://docs.discord.com/developers/topics/rate-limits#invalid-request-limit-aka-cloudflare-bans)).
Luna counts these responses in a one-second-resolution sliding window and **stops sending
before the threshold** (90% by default), returning `RequestsHalted` with the time until the
window drains. It also:

- disables authenticated requests after the first 401, since a rejected token fails every request after it;
- never retries a webhook that returned 404 (Discord restricts repeated calls to deleted webhooks);
- learns per-route buckets from `X-RateLimit-*` headers instead of hard-coding them, keyed by major parameters;
- enforces the 50 requests/second global limit (interaction callbacks are exempt, as Discord specifies);
- splits the global and invalid-request budgets between the workers of one supervisor, since both limits are per token or per IP, not per process;
- percent-encodes every route parameter and rejects `.`/`..`, so user input cannot redirect a request to another endpoint.

On the gateway, it respects 120 sends per 60 seconds (with headroom for heartbeats), identifies
in `shard_id % max_concurrency` buckets five seconds apart, and refuses to identify once only
`identify_reserve` daily session starts remain. Running out of them makes Discord reset the token.

`RestClient.stats()` exposes the live 401/403/429 counts; they are also exported as metrics.

## Cache

Each resource (guilds, channels, roles, emojis, users, members, messages, voice states) has its own
`Limit`: off, capped (least recently used entries evicted in batches), and/or a TTL. Entries are
compact Rust structs: `u64` ids, packed 16-byte image hashes, no spare string capacity.
Presences are never cached.

```python
CachePolicy(
    members=Limit.at_most(50_000, ttl=3600),
    messages=Limit.off(),
    member_guilds=frozenset({guild_id}),   # only cache members of some guilds
    message_content=False,                 # keep message metadata, drop text
)
bot.set_cache_policy(CachePolicy.minimal())   # applies immediately, evicting what no longer fits
bot.cache.clear("members"); bot.cache.evict_guild(guild_id); bot.cache.sweep()
```

Only events with a listener cross into Python, so unused event types cost one cache update and nothing more.

## Restarts, snapshots and zero-downtime deploys

- **Session revive.** `bot.close()` with a `SnapshotConfig` or Redis configured freezes the shards
  without ending their sessions and saves them with exact sequence numbers. The next start within
  `max_session_age` resumes instead of identifying; Discord replays what was missed.
- **Cache survives restarts.** Snapshots (a versioned, checksummed binary file, or a Redis key) are written
  periodically and on shutdown. Periodic snapshots hold only the cache: resuming from an older
  sequence number would replay events the bot already handled.
- **Rolling restart to new code**: `luna-supervisor --clusters 4 -- python bot.py`, then `restart`
  on stdin (or SIGHUP). For each cluster, a new worker boots the new code, the old worker freezes and
  hands over its cache and sessions, and the new worker resumes them. No event is lost or handled twice.
  If the new code fails to boot, the old worker keeps running.
- **Resharding**: `reshard 32`. A full new generation identifies with delivery off and fills its cache,
  then delivery switches over and the old generation shuts down. Events that arrive between the two
  switches (a few milliseconds) are dropped, not duplicated.
- **Extensions** can be reloaded in place with `bot.reload_extension("cogs.music")`; shards stay connected.

With Redis (`redis_url=...`), identify buckets and the daily session budget are shared across
processes and hosts, and frozen sessions are handed over through Redis with `GETDEL`, so two
processes can never resume the same session.

## Commands

`@command`, `@hybrid_command`, `@slash_command`, `@group` and `@hybrid_group`, with cogs. What differs from discord.py:

- **Parameters are plain annotations**, and validation is the same for prefix and slash:
  `days: Annotated[int, Option(min_value=0, max_value=7)] = 0`, `Literal[...]` and `Enum` become
  choices, keyword-only parameters take the rest of the line, `User`/`Member`/`Role`/`PartialChannel`/`Attachment`
  resolve from mentions, the cache, or interaction data.
- **`ctx.send` returns the `Message` in every case**: prefix message, initial interaction response,
  edit of a deferred response, or follow-up.
- **Mentions are safe by default**: `@everyone` and roles are never pinged unless you pass `allowed_mentions`.
- **Permission checks fail closed**: `has_permissions` never passes in DMs, and prefix commands
  compute permissions from cached roles and overwrites (in Rust). If those aren't cached, no permissions.
- **Command sync is a diff**: slash commands are uploaded only when Discord's copy differs.
- **Events are classes, not strings**: `@bot.listen(MessageCreate)` hands you a typed `MessageCreate`.

## Metrics and blocked event loops

Pass `metrics=` any object implementing `MetricsSink`. Built in: `PrometheusSink` (serves
`/metrics` on 127.0.0.1 with a series cap), `PostHogSink` (batched, bounded buffer, off-loop HTTP)
and `CallbackSink` for StatsD, Datadog or anything else. Luna reports gateway events, shard latency
and status, REST requests and invalid-request window usage, cache sizes and evictions, command
usage, errors and latency, and handler errors and in-flight count.

The **loop watchdog** samples the event loop thread's Python stack from a separate thread while the
loop is stalled. It reports how long the stall lasted and the line most often on top of the stack,
e.g. `cogs/music.py:88 in fetch_lyrics`, as a log warning, metrics, and a `LoopBlocked` event.

## Typing

basedpyright runs with `typeCheckingMode = "all"`, plus `reportAny` and `reportExplicitAny` as errors,
over the library, tests and example. The only code that touches untyped runtime annotations is
`luna/_introspect.py`, which hands everything back as `object` for the caller to narrow.

## Development

The [documentation](docs/index.md) is configured for Read the Docs and includes setup guides and a
generated comparison of Luna's typed REST endpoints with Discord's API reference.

```sh
uv sync                     # builds the Rust extension via maturin
uv run pytest
uv run basedpyright
uv run ruff check python tests examples
cargo test -p luna-core     # includes a gateway test that freezes and resumes against a local server
cargo clippy --workspace --all-targets
```

## Not done yet

- Voice, zstd-stream compression, and Components v2 layouts.
- Most REST endpoints have no typed wrapper. Use `bot.rest.raw(Route.of(...), json=...)`, which
  gets the same rate limiting and invalid-request guard.
- Redis over TLS (`rediss://`) is not compiled in. Keep Redis on a private network.
- Snapshot files are checksummed, not signed. Anyone who can write the snapshot directory decides
  what the cache starts with, so keep it writable only by the bot's user.
