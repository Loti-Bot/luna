# Loops and scheduled jobs

{mod}`luna.tasks` has two kinds of background work. A **loop** runs fixed code on a fixed
schedule. A **job** is work the bot decides on at runtime (a reminder, a temporary ban ending,
a giveaway draw), stored until it is due and run across restarts.

## Loops

```{literalinclude} snippets/tasks.py
:language: python
:start-after: "# [docs:loops]"
:end-before: "# [/docs:loops]"
```

- `seconds=`, `minutes=` and `hours=` add up to an interval. `time=` takes one `datetime.time` or
  a list of them and runs daily at each; naive times are UTC.
- `now=False` waits one interval before the first run (it has no effect with `time=`), and
  `count=` stops the loop after that many runs.
- `shard=0` runs the loop only in the process that owns shard 0. Without it, a loop runs in
  every cluster.
- `self.refresh` on an instance is the running `Loop`: `.is_running`, `.runs`, `.cancel()` and
  `await .stop()`.

Loops start with their cog and stop when it is removed or its extension reloads.
`@bot.loop(...)` does the same for plain functions:

```{literalinclude} snippets/tasks.py
:language: python
:start-after: "# [docs:bot-loop]"
:end-before: "# [/docs:bot-loop]"
```

Loops run only while the bot is live (connected, with event delivery on), so during a rolling
restart a loop never runs in both workers. A run that raises is logged and counted, and the loop
continues. Runs never overlap: a run that overruns its interval skips the missed slots instead
of firing them in a burst.

## Scheduled jobs

```{literalinclude} snippets/tasks.py
:language: python
:start-after: "# [docs:jobs]"
:end-before: "# [/docs:jobs]"
```

- **Typed payloads.** The handler's first parameter's annotation is the payload type. It is
  checked when you call `schedule` and decoded back into a `Reminder` when the job runs, even
  after a restart. A handler can also take `job: Job[...]` (id, key, attempt, `run_at`,
  `lateness`), or no parameters at all: `await cleanup.schedule(after=...)`.
- **Keys.** `key=` makes a job addressable. Scheduling the same key again replaces the job
  (`replace=False` keeps the existing one). `.get(key)`, `.cancel(key)` and
  `.pending(prefix=...)` look jobs up, and `schedule` returns a `Job` you can `await job.cancel()`.
- **Repeating jobs.** `every=timedelta(days=1)` repeats until cancelled, so each guild can have
  its own daily digest. Slots missed while the bot was down run once, not in a burst.
- **Failures.** A run that raises is retried `retries` times with exponential `backoff`, then
  logged (or handed to `bot.scheduler.on_error`). `max_lateness` drops runs that came due too
  long ago, for example during an outage.

Jobs run only while the bot is live, like loops, so a rolling restart never runs one in both
workers. Delivery is at least once, so a handler should tolerate the rare repeat. Reloading an
extension does not lose jobs: those that come due while their cog is unloaded wait until it is
back.

Default names are `"<Cog>.<method>"` (or the function name for `@bot.scheduler.job()`). Stored
jobs refer to their type by this name, so pass `name=` if you might rename the method.

## Job stores

```{literalinclude} snippets/tasks.py
:language: python
:start-after: "# [docs:stores]"
:end-before: "# [/docs:stores]"
```

| Store | Keeps jobs |
| --- | --- |
| `MemoryStore` (default) | Until the process exits. |
| `FileStore("data/jobs")` | In one JSON file per shard. |
| `RedisStore()` | In one key per shard, on the bot's Redis connection (`RedisStore(url)` opens its own). |

Each shard's jobs are written only by the process that owns the shard, so clusters share a
store without locks, and after a reshard jobs follow their guild to its new shard. Other
backends implement `JobStore`.
