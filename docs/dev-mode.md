# Development mode

Restarting a bot for every edit is slow: each start identifies every shard again, spends a
session start (Discord allows 1000 a day), and waits for `READY` and guild streaming before
the first command answers. Development mode reloads the extensions you edit inside the
running process instead. Shards stay connected and the cache stays warm.

## Turning it on

```python
from luna import Bot
from luna.dev import enable_dev_mode


class MyBot(Bot):
    async def setup_hook(self) -> None:
        await self.load_extension("mybot.cogs.music")
        await self.load_extension("mybot.cogs.admin")
        enable_dev_mode(self, guild_id=123456789012345678)
```

Then run the bot with `LUNA_DEV=1`:

```console
$ LUNA_DEV=1 python -m mybot
```

`enable_dev_mode` does nothing unless `LUNA_DEV` is `1`, `true`, `yes` or `on`, so the call can
stay in your code and production runs are unaffected. Pass `enabled=True` to turn it on
regardless of the environment, or `enabled=False` to keep it off.

| Setting | Default | Meaning |
| --- | --- | --- |
| `guild_id` (or `LUNA_DEV_GUILD`) | none | Sync application commands to this guild only. |
| `interval` | 0.5 s | How often source files are checked. |
| `debounce` | 0.3 s | How long files must stay unchanged before a reload. |

It returns the `DevMode` watcher, or `None` when dev mode is off. `await dev.stop()` stops it.

## What happens on an edit

Every `interval` seconds the watcher compares the modification time and size of each loaded
extension's source. A plain module is one file; a package extension (`mybot/cogs/music/__init__.py`)
is every `.py` file under its folder. Extensions loaded after `enable_dev_mode` are picked up too.

Once a changed extension's files have been still for `debounce` seconds, the watcher calls
`bot.reload_extension(name)`: the extension's cogs are removed (their loops stop and
`cog_unload` runs), its `teardown(bot)` runs if it has one, the module and its submodules are
imported again, and `setup(bot)` runs. A log line on `luna.dev` reports the time taken.

Polling uses only the standard library. Fifty extension files at the default interval cost about
a hundred `stat` calls a second, which does not justify a native file-watcher dependency for a
feature that is off in production. The watcher runs as a bot loop, so it polls only while the
bot is live and stops when the bot closes.

### When the new code is broken

A syntax error, a failing import, or an exception from `setup` is logged with its traceback and
the previous version is put back: cogs the failed `setup` already added are removed, the old
module object goes back into `sys.modules`, and its `setup` runs again. The bot keeps answering
with the last working code. Save a fix and it reloads as usual.

`Bot.reload_extension` called directly does not roll back; a failure there leaves the extension
unloaded. The rollback lives in `luna.dev`.

## Command sync to a dev guild

Global application commands can take up to an hour to reach every client. Guild commands
update at once. With `guild_id` set:

- the global sync at startup is turned off, so a development run never overwrites the commands
  your production bot registered;
- on the first check, and after any reload that changed the command tree, the watcher uploads
  your global commands plus that guild's own commands to the guild. Unchanged trees cause no
  requests, so editing a handler body does not spend Discord's daily command-creation limit.

If the same application also has those commands registered globally, the guild shows both
copies. Use a separate application for development, or clear its global commands.

Without `guild_id`, reloads never sync. Call `await bot.sync_commands()` yourself (for example
from `jsk`) when you want to push.

## What cannot be hot reloaded

Reloading replaces Python code in extensions. Anything decided when the process starts, or
held outside an extension, needs a restart:

- **The Rust core.** `luna._native` (gateway, rate limiter, cache, database engine) is a compiled
  extension; Python cannot unload it. Rebuild with `uv sync` and restart.
- **Intents.** They are sent in `IDENTIFY`. Changing them means reconnecting every shard.
- **Shard configuration.** Shard count, shard ids, compression, `large_threshold` and the other
  `ShardConfig` fields are fixed when shards connect.
- **The `Bot` subclass and its constructor arguments**, including `setup_hook`, the prefix
  resolver, `CachePolicy` passed at startup (use `bot.set_cache_policy` at runtime instead), REST,
  Redis and snapshot settings.
- **Code outside the extension.** Helper modules that are not part of the extension's package stay
  imported as they were. Put shared code inside the extension package, or restart after editing it.
- **Commands and listeners added in `setup` directly** (with `bot.add_command`, `bot.listen` or
  `bot.loop`) rather than through a cog are only removed if the extension's `teardown(bot)` removes
  them. Cogs are cleaned up automatically, so prefer them.
- **Objects that outlive a reload.** Views registered with `bot.add_view`, tasks started with
  `asyncio.create_task` and any object stored outside the module keep running the old code until
  they are replaced. Remove them in `cog_unload` or `teardown` so the new `setup` registers fresh
  ones. Cog loops and job types are handled for you.
