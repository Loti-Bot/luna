# Cogs and extensions

A cog is a class that groups commands, event listeners, [loops and jobs](tasks.md). An extension
is a module with a `setup(bot)` function, usually adding one or more cogs, that can be loaded,
unloaded and reloaded while the bot runs.

## Cogs

```{literalinclude} snippets/cogs.py
:language: python
:start-after: "# [docs:cog]"
:end-before: "# [/docs:cog]"
```

Subclass `Cog[MyBot]` so the hooks and `ctx.bot` are typed with your bot class. The cog's name
is the class name unless you pass `name=` as above; `bot.cogs` maps names to loaded cogs.

- `await bot.add_cog(cog)` calls `cog_load`, then registers the cog's commands, listeners, loops
  and jobs. Adding two cogs with the same name raises `LunaError`.
- `await bot.remove_cog(name)` stops the cog's loops, unregisters everything, then calls
  `cog_unload`.
- `cog_check` and `cog_command_error` are described in [Commands](commands.md#checks-and-cooldowns).

Commands and listeners are bound to the instance, so two instances of one cog class keep
separate state.

## Events

Listeners subscribe by event class, not by string, and receive a typed object:
`@listen(MessageCreate)` in a cog, or `@bot.listen(MessageCreate)` outside one. The classes are
in {mod}`luna.events`.

```{literalinclude} snippets/cogs.py
:language: python
:start-after: "# [docs:listen]"
:end-before: "# [/docs:listen]"
```

Only events with a listener cross into Python, so an event type nobody listens to costs one
cache update in Rust and nothing more.

## Extensions

An extension is any importable module with an async `setup(bot)` function, and optionally an
async `teardown(bot)`:

```{literalinclude} snippets/extension.py
:language: python
:start-after: "# [docs:extension]"
:end-before: "# [/docs:extension]"
```

Load extensions in `setup_hook`, which runs once before the shards connect:

```{literalinclude} snippets/cogs.py
:language: python
:start-after: "# [docs:bot]"
:end-before: "# [/docs:bot]"
```

- `await bot.load_extension("cogs.music")` imports the module and awaits its `setup`. Loading
  one twice raises `LunaError`, as does a module without `setup`.
- `await bot.unload_extension("cogs.music")` removes every cog defined in that module, awaits
  `teardown` if there is one, and drops the module from `sys.modules`.
- `await bot.reload_extension("cogs.music")` unloads and loads again, picking up code changes.
  Shards stay connected throughout.

Under a supervisor, `await supervisor.forward("reload", [...])` can reload an extension in every
worker; see [Clustering](clustering.md#operator-commands).
