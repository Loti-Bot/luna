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

## REST

`bot.rest` has a typed method for every documented HTTP endpoint (see the
[coverage report](docs/coverage.md)). The methods are grouped by Discord resource under
`luna/rest/endpoints/`, and request bodies are `...Payload` structs from `luna.models`, where an
unset field is left out and `None` clears a value:

```python
await bot.rest.edit_member(guild_id, user_id, MemberEditPayload(nick=None), reason="reset nickname")
```

Webhook and interaction token routes are sent without the bot token. Routes that need a user's
OAuth2 token go through `bot.rest.oauth2(access_token)`: it shares the invalid-request budget
(which is per IP) but gets its own rate limit buckets, and a rejected user token never disables
the bot token. Anything else is still reachable with `bot.rest.raw(Route.of(...), json=...)`.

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
- **Autoscaling**: `luna-supervisor --autoscale --shards-per-cluster 16 -- python bot.py` checks
  Discord's recommended shard count every 30 minutes and reshards (as above, without a gap) when it
  grows, adding clusters to keep about 16 shards in each. The count is rounded up to a multiple of
  `max_concurrency`. `--headroom 0.25` runs 25% above the recommendation; `--min-shards` and
  `--max-shards` bound it. Shrinking is opt-in with `--scale-down`. Scaling waits at least an hour
  after the previous scale, and is skipped while the daily session-start budget couldn't cover a
  full re-identify. Type `scale` on stdin to check now. From code, use
  `AutoScaler(supervisor, fetch, AutoScalePolicy(...)).run()`.
- **Extensions** can be reloaded in place with `bot.reload_extension("cogs.music")`; shards stay connected.
- **Operator commands**: `await supervisor.forward("reload", ["music"])` runs the bot's
  `on_supervisor_command` override in every worker and returns each cluster's reply.
- **Clusters on several servers**: the supervisor coordinates and `luna-node` runs clusters on each
  server. Both read the same `LUNA_CLUSTER_SECRET`, at least 16 random characters:

  ```sh
  # coordinator
  luna-supervisor --clusters 8 --listen 0.0.0.0:7400 -- python bot.py
  # every worker server
  luna-node --connect coordinator.internal:7400 --capacity 4 --mesh-ports 7500-7599 -- python bot.py
  ```

  Each cluster goes to the node with the most free capacity (`--local-capacity N` also runs some on
  the coordinator). `status` shows where each cluster runs. Rolling restarts keep each cluster on its
  server, because the handoff snapshot is a local file. If a node drops off, its clusters start again
  on the remaining nodes after `--node-grace` seconds and resume the sessions they saved to Redis. The
  node only runs its own command, and the supervisor can only set `LUNA_*` variables for it. As a
  service, pass `--control /run/luna/control` so commands come from that FIFO instead of stdin.
  [`examples/mesh`](examples/mesh) deploys a fleet like this across AWS, DigitalOcean and Google Cloud.
- **Cluster-to-cluster mesh**: each worker runs a Rust mesh node, and the supervisor gives every worker
  the address of every other cluster, so clusters talk directly in one hop, never through the
  supervisor. Each pair of workers shares one persistent TCP link. Requests are pipelined with
  correlation ids, frames queued meanwhile go out in one flush, and a slow receiver pushes back on
  the sender instead of buffering without bound. Payloads are MessagePack:

  ```python
  @bot.cluster.handler("guild_count")
  async def guild_count(message: ClusterMessage) -> int:
      return len(bot.cache.guild_ids())

  counts = await bot.cluster.broadcast("guild_count", type=int)          # {cluster: int | ClusterRequestError}
  info = await bot.cluster.request_guild(guild_id, "member", [guild_id, user_id], type=MemberInfo)
  await bot.cluster.publish("invalidate", {"guild": guild_id})           # fire and forget, every cluster
  ```

  `request` raises `ClusterRequestError` when the remote handler raises or the cluster is unreachable,
  and `ClusterTimeout` after `within` seconds. A bot running on its own is a single cluster that
  answers its own requests, so the same code works without a supervisor. Links authenticate with a
  mutual HMAC-SHA256 challenge using a key derived from the cluster secret. Add
  `--tls-cert/--tls-key/--tls-ca` on both commands to encrypt the supervisor link and the mesh with
  TLS when traffic crosses an untrusted network.

With Redis (`redis_url=...`), identify buckets and the daily session budget are shared across
processes and hosts, and frozen sessions are handed over through Redis with `GETDEL`, so two
processes can never resume the same session. `rediss://` URLs use TLS and verify the server
certificate.

Snapshots are checksummed. Give `SnapshotConfig(key=...)` at least 32 secret bytes and they are
also signed with HMAC-SHA256: unsigned or tampered snapshots, from a file or Redis, are then
ignored. Without a key, whoever can write the snapshot decides what the cache starts with.
Independently, a session is only resumed against a Discord gateway host, so a forged snapshot or
Redis entry cannot make a shard send the bot token elsewhere.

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

## Recurring tasks

```python
from datetime import time
from luna.tasks import loop

class Reports(Cog[MyBot]):
    @loop(minutes=10)
    async def refresh(self) -> None: ...

    @loop(time=time(9, 0), shard=0)       # daily at 09:00 UTC, in one process only
    async def daily(self) -> None: ...
```

Loops start with their cog and stop when it is removed or its extension reloads; `@bot.loop(...)`
does the same for plain functions. They run only while the bot is live, so during a rolling
restart a job never runs in both workers. A run that raises is logged and counted, and the loop
continues; a run that overruns its interval skips the missed slots instead of firing them in a
burst. `self.refresh` is the running loop: `.is_running`, `.runs`, `.cancel()`, `await .stop()`.

## Scheduled jobs

Loops repeat fixed code. Jobs are work the bot decides on at runtime (a reminder, a temp ban
ending, a giveaway draw), stored until they are due and run across restarts.

```python
from datetime import timedelta
from uuid import uuid4
import msgspec
from luna.models import PartialChannel
from luna.tasks import Job, RedisStore, job

class Reminder(msgspec.Struct):
    channel_id: int
    user_id: int
    text: str

class Reminders(Cog[MyBot]):
    @job(retries=3, max_lateness=timedelta(days=1))
    async def deliver(self, reminder: Reminder, job: Job[Reminder]) -> None:
        late = f" (sorry, {job.lateness.seconds // 60} min late)" if job.lateness > timedelta(minutes=1) else ""
        await PartialChannel(id=reminder.channel_id).send(f"<@{reminder.user_id}> {reminder.text}{late}")

    @hybrid_command(description="Remind you about something")
    async def remind(self, ctx: Context[MyBot], minutes: int, text: str) -> None:
        reminder = Reminder(ctx.channel_id, ctx.author.id, text)
        scheduled = await self.deliver.schedule(
            reminder,
            after=timedelta(minutes=minutes),
            key=f"{ctx.author.id}:{uuid4()}",    # findable per user, see below
            guild_id=ctx.guild_id,                # runs in the process that owns the guild
        )
        await ctx.send(f"I'll remind you <t:{int(scheduled.run_at.timestamp())}:R>.", ephemeral=True)

    @hybrid_command(description="List your reminders")
    async def reminders(self, ctx: Context[MyBot]) -> None:
        mine = await self.deliver.pending(prefix=f"{ctx.author.id}:")
        lines = [f"<t:{int(j.run_at.timestamp())}:R> {j.data.text}" for j in mine]
        await ctx.send("\n".join(lines) or "Nothing pending.", ephemeral=True)

MyBot(token, redis_url="redis://localhost", job_store=RedisStore())
```

- **Typed payloads.** The handler's first parameter's annotation is the payload type. It is
  checked when you call `schedule` and decoded back into a `Reminder` when the job runs, even
  after a restart. A handler can also take `job: Job[...]` (id, key, attempt, `run_at`,
  `lateness`), or no parameters at all: `await cleanup.schedule(after=...)`.
- **Keys.** `key=` makes a job addressable. Scheduling the same key again replaces the job
  (`replace=False` keeps the existing one). `.get(key)`, `.cancel(key)` and `.pending(prefix=...)`
  look jobs up, and `schedule` returns a `Job` you can `await job.cancel()`.
- **Repeating jobs.** `every=timedelta(days=1)` repeats until cancelled, so each guild can have
  its own daily digest. Slots missed while the bot was down run once, not in a burst.
- **Failures.** A run that raises is retried `retries` times with exponential `backoff`, then
  logged (or handed to `bot.scheduler.on_error`). `max_lateness` drops runs that came due too
  long ago, for example during an outage.
- **Stores.** The default `MemoryStore` loses jobs on restart. `FileStore("data/jobs")` writes one
  JSON file per shard. `RedisStore()` uses one key per shard on the bot's Redis connection, or
  `RedisStore(url)` opens its own. Each shard's jobs are written only by the process that owns
  the shard, so clusters share a store without locks, and after `reshard` jobs follow their
  guild to its new shard. Other backends implement `JobStore`.

Jobs run only while the bot is live, like loops, so a rolling restart never runs one in both
workers. Delivery is at least once, so a handler should tolerate the rare repeat. Reloading an
extension does not lose jobs: those that come due while their cog is unloaded wait until it is
back. Default names are `"<Cog>.<method>"` (or the function name for
`@bot.scheduler.job()`). Stored jobs refer to their type by this name, so pass `name=` if you
might rename the method.

## Voice

```python
client = await bot.voice.join(guild_id, channel_id)
track = await client.play("song.mp3")      # a path or the file's bytes
await track.ended()                        # "finished", "stopped" or "failed"
await client.leave()
```

The voice connection, encryption (including Discord's DAVE end-to-end encryption) and Opus
encoding run in Rust through songbird; Luna does the gateway handshake and follows moves, server
changes and disconnects. A voice connection belongs to one process: handing over or closing
leaves every channel.

## Components v2

`luna.models` has the layout components (`Container`, `Section`, `TextDisplay`, `MediaGallery`,
`FileDisplay`, `Separator`, `Thumbnail`) and the modal ones (`Label`, the user/role/channel
selects, `FileUpload`, `RadioGroup`, `CheckboxGroup`, `Checkbox`). Pass them as `components=`
to `ctx.send`, `channel.send`, `message.reply`, `message.edit` and the other send methods: a
layout sets the `IS_COMPONENTS_V2` flag by itself. Discord rejects such a message with `content`
or embeds, so the send methods are overloaded to make passing both a type error (and a
`ValueError` at runtime). Put the text in a `TextDisplay` instead.

## Persistent views

A `View` routes button and select clicks to its methods by `custom_id` alone, so no state has to
be stored and messages keep working across restarts, rolling deploys and clusters:

```python
from luna.views import ButtonStyle, ComponentContext, View, button, select

class Tickets(View[MyBot]):
    @button("Open ticket", style=ButtonStyle.SUCCESS)
    async def open(self, ctx: ComponentContext[MyBot]) -> None:
        await ctx.interaction.respond("Opened.", ephemeral=True)

    @button("Close", style=ButtonStyle.DANGER, custom_id="tickets:close:{ticket}")
    async def close(self, ctx: ComponentContext[MyBot]) -> None:
        await close_ticket(int(ctx.params["ticket"]))
        await ctx.interaction.update_message(components=[])

class MyBot(Bot):
    async def setup_hook(self) -> None:
        self.add_view(Tickets())

await channel.send("Need help?", components=Tickets().rows(ticket=42))
```

- An item's id defaults to `ClassName.method`. Renaming either one breaks the buttons on messages that were already sent, so set `custom_id=` on anything you might rename.
- `{name}` placeholders carry per-message state into `ctx.params`. Rendered ids are capped at 100 characters.
- Items fill rows in declaration order: five buttons, or one select, per row. A layout that cannot fit fails when the class is defined.
- `view.component("close", ticket=42)` gives one item, for a Components v2 `Section` accessory.
- `bot.add_view(view, message_id=...)` binds a view to one message. That view takes precedence over views registered for every message.
- Adding a view of the same class again replaces it, so extension reloads just call `add_view` again. A different class that claims the same id raises `LunaError`.
- Override `interaction_check` to drop clicks and `on_error` to handle callback failures (logged by default).

## Commands

`@command`, `@hybrid_command`, `@slash_command`, `@group` and `@hybrid_group`, with cogs. What differs from discord.py:

- **Parameters are plain annotations**, and validation is the same for prefix and slash:
  `days: Annotated[int, Option(min_value=0, max_value=7)] = 0`, `Literal[...]` and `Enum` become
  choices, keyword-only parameters take the rest of the line, `User`/`Member`/`Role`/`PartialChannel`/`Attachment`
  resolve from mentions, the cache, or interaction data.
- **Autocomplete is a cog method**: `@buy.autocomplete("item")` on
  `async def _(self, ctx, current: str) -> list[Choice]` offers up to 25 suggestions as the user
  types. It runs before any checks, so return nothing the caller shouldn't see.
- **`ctx.send` returns the `Message` in every case**: prefix message, initial interaction response,
  edit of a deferred response, or follow-up.
- **Mentions are safe by default**: `@everyone` and roles are never pinged unless you pass `allowed_mentions`.
- **Permission checks fail closed**: `has_permissions` never passes in DMs, and prefix commands
  compute permissions from cached roles and overwrites (in Rust). If those aren't cached, no permissions.
- **Owners**: `@is_owner()` admits only `bot.owner_ids`. Pass `Bot(owner_ids=[...])`, or leave it out
  to use the application's owner or accepted team members. Assign `bot.owner_ids` to change it live.
- **Command sync is a diff**: slash commands are uploaded only when Discord's copy differs.
- **Events are classes, not strings**: `@bot.listen(MessageCreate)` hands you a typed `MessageCreate`.

## Jishaku

`Bot(..., jishaku=True)` adds an owner-only `jsk` group, ported from
[Jishaku](https://github.com/scarletcafe/jishaku): `jsk py` (async eval with `yield`), `jsk sh`,
extension reloads, `jsk exec @user #channel <command>`, `jsk permtrace` and more. Turn it on or
off at runtime with `await bot.enable_jishaku()` / `await bot.disable_jishaku()` or as the
`luna.jishaku` extension, and switch feature groups with `jsk disable shell` / `jsk enable shell`.
See [docs/jishaku.md](docs/jishaku.md).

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

- Receiving voice audio. The bot can play into a channel but does not decode what others say.
