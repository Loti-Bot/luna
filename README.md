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
| `crates/luna-db` | Pure Rust storage engine behind `luna.database`: memory, JSON, SQLite, Postgres and Scylla. |
| `crates/luna-native` | PyO3 bindings, imported as `luna._native`. |
| `python/luna` | The typed public API: `Bot`, commands, events, models, metrics, cluster supervisor. |

## Rate limits and the Cloudflare ban

Discord bans an IP for a while after **10,000 responses with status 401, 403 or 429 in 10
minutes**
([docs](https://docs.discord.com/developers/topics/rate-limits#invalid-request-limit-aka-cloudflare-bans)).
Luna counts these responses in a one-second-resolution sliding window and **stops
sending before the threshold** (90% by default), returning `RequestsHalted` with the time until
the window drains. It also learns per-route buckets from headers, enforces the global limit,
stops using a rejected token, splits the budgets between the workers of one supervisor, and
refuses to identify once only `identify_reserve` daily session starts remain. See
[REST and rate limits](docs/rate-limits.md).

## REST

`bot.rest` has a typed method for every documented HTTP endpoint (see the
[coverage report](docs/coverage.md)), with `...Payload` request bodies where an unset field is
left out and `None` clears a value:

```python
await bot.rest.edit_member(guild_id, user_id, MemberEditPayload(nick=None), reason="reset nickname")
```

User OAuth2 routes go through `bot.rest.oauth2(access_token)`, and anything else is reachable
with `bot.rest.raw(Route.of(...), json=...)`. See [REST and rate limits](docs/rate-limits.md).

## Cache

Each resource (guilds, channels, roles, emojis, users, members, messages, voice states) has its own
`Limit`: off, capped (least recently used entries evicted in batches), and/or a TTL. Entries are
compact Rust structs, presences are never cached, and only events with a listener cross into
Python. Policies can be swapped at runtime. See [Cache](docs/cache.md).

## Restarts, snapshots and zero-downtime deploys

- **Session revive and snapshots.** A clean close freezes the shards and saves their sessions,
  and the next start resumes them; the cache is snapshotted to a checksummed file or Redis, and
  signed with HMAC-SHA256 when you give a key.
- **Rolling restarts** (`luna-supervisor --clusters 4 -- python bot.py`, then `restart`) hand each
  cluster's cache and sessions to a worker running the new code. No event is lost or handled twice.
- **Resharding and autoscaling** start a new generation with delivery off and switch over when it
  is ready.
- **Clusters on several servers** run under `luna-node`, and every cluster talks to every other
  directly over an authenticated, optionally TLS-encrypted **mesh**:

  ```python
  counts = await bot.cluster.broadcast("guild_count", type=int)          # {cluster: int | ClusterRequestError}
  info = await bot.cluster.request_guild(guild_id, "member", [guild_id, user_id], type=MemberInfo)
  ```

See [Clustering, restarts and the mesh](docs/clustering.md), and
[`examples/mesh`](examples/mesh) for a fleet deployed across AWS, DigitalOcean and Google Cloud.

## Database

`luna.database` stores msgspec models in SQLite, Postgres, Scylla, a JSON file or memory, with
the same queries on each:

```python
class Member(Model, primary_key=("guild_id", "user_id")):
    guild_id: int
    user_id: int
    xp: int = 0
    guild: Guild | None = belongs_to("guild_id")

top = await db.members.where(Member.guild_id == g).order_by(desc(Member.xp)).limit(10).include(Member.guild)
await db.members.update((g, u), xp=Member.xp + 5)
```

See the [database guide](docs/database.md) for keys, relations, transactions and what each
backend can and cannot do.

## Recurring tasks and scheduled jobs

```python
class Reports(Cog[MyBot]):
    @loop(minutes=10)
    async def refresh(self) -> None: ...

    @job(retries=3, max_lateness=timedelta(days=1))
    async def deliver(self, reminder: Reminder, job: Job[Reminder]) -> None: ...
```

Loops repeat fixed code while the bot is live, so during a rolling restart a loop never runs in
both workers. Jobs are typed work the bot schedules at runtime (`await self.deliver.schedule(...)`),
stored until they are due; `FileStore` and `RedisStore` keep them across restarts. See
[Loops and scheduled jobs](docs/tasks.md).

## Voice

```python
client = await bot.voice.join(guild_id, channel_id)
track = await client.play("song.mp3")      # a path or the file's bytes
await track.ended()                        # "finished", "stopped" or "failed"
```

Encryption (including Discord's DAVE end-to-end encryption) and Opus encoding run in Rust through
songbird. See [Voice](docs/voice.md).

## Persistent views and Components v2

A `View` routes button and select clicks to its methods by `custom_id` alone, so no state has to
be stored and messages keep working across restarts, rolling deploys and clusters. Components v2
layouts (`Container`, `Section`, `TextDisplay`, ...) can be passed as `components=` to any send
method, and passing them together with `content` is a type error. See
[Views and components](docs/views.md).

## Commands

`@command`, `@hybrid_command`, `@slash_command`, `@group` and `@hybrid_group`, with cogs. What differs from discord.py:

- **Parameters are plain annotations**, and validation is the same for prefix and slash.
- **Autocomplete is a cog method**: `@buy.autocomplete("item")`.
- **`ctx.send` returns the `Message` in every case.**
- **Mentions are safe by default**: `@everyone` and roles are never pinged unless you pass `allowed_mentions`.
- **Permission checks fail closed**: `has_permissions` never passes in DMs, and prefix commands
  compute permissions from cached roles and overwrites (in Rust).
- **Command sync is a diff**: slash commands are uploaded only when Discord's copy differs.
- **Events are classes, not strings**: `@bot.listen(MessageCreate)` hands you a typed `MessageCreate`.

See [Commands](docs/commands.md) and [Cogs and extensions](docs/cogs.md).

## Jishaku

`Bot(..., jishaku=True)` adds an owner-only `jsk` group, ported from
[Jishaku](https://github.com/scarletcafe/jishaku): `jsk py` (async eval with `yield`), `jsk sh`,
extension reloads, `jsk exec @user #channel <command>`, `jsk permtrace` and more. See
[docs/jishaku.md](docs/jishaku.md).

## Metrics and blocked event loops

Pass `metrics=` any object implementing `MetricsSink`. Built in: `PrometheusSink`, `PostHogSink`
and `CallbackSink`. The **loop watchdog** reports how long the event loop stalled and the line most
often on top of the stack, e.g. `cogs/music.py:88 in fetch_lyrics`. See
[Metrics and the loop watchdog](docs/metrics.md).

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

- Receiving voice audio. The bot can play into a channel but does not decode what others say.
