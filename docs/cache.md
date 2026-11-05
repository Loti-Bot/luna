# Cache

The cache lives in Rust and is filled from gateway events. Each resource (guilds, channels,
roles, emojis, users, members, messages, voice states) has its own `Limit`, and entries are
compact structs: `u64` ids, packed 16-byte image hashes, no spare string capacity. Presences are
never cached.

## Policy

```{literalinclude} snippets/cache.py
:language: python
:start-after: "# [docs:policy]"
:end-before: "# [/docs:policy]"
```

A `Limit` is off, capped, and/or expiring:

| Limit | Meaning |
| --- | --- |
| `Limit()` or `Limit.unbounded()` | Keep everything. |
| `Limit.off()` | Cache nothing of this kind. |
| `Limit.at_most(n)` | Keep at most `n`; least recently used entries are evicted in batches. |
| `Limit.at_most(n, ttl=s)` | As above, and drop an entry `s` seconds after its last update. |

The defaults keep all guilds, channels, roles, emojis and voice states, up to 100,000 users and
members, and up to 10,000 messages for an hour, with at most 50 per channel
(`messages_per_channel`). `member_guilds` limits member caching to some guilds, and
`message_content=False` keeps message metadata without the text.

There are presets too:

```{literalinclude} snippets/cache.py
:language: python
:start-after: "# [docs:presets]"
:end-before: "# [/docs:presets]"
```

Pass the policy to the bot:

```{literalinclude} snippets/cache.py
:language: python
:start-after: "# [docs:bot]"
:end-before: "# [/docs:bot]"
:dedent:
```

## Reading

```{literalinclude} snippets/cache.py
:language: python
:start-after: "# [docs:reads]"
:end-before: "# [/docs:reads]"
:dedent:
```

Lookups return small read-only objects (`CachedGuild`, `CachedMember` and so on in
{mod}`luna.cache`) or `None`. `member_permissions` computes permissions from cached roles and
overwrites, the same way prefix command [checks](commands.md#checks-and-cooldowns) do.

## Changing it at runtime

```{literalinclude} snippets/cache.py
:language: python
:start-after: "# [docs:runtime]"
:end-before: "# [/docs:runtime]"
:dedent:
```

`set_cache_policy` applies immediately and evicts what no longer fits. A sweep drops expired
entries and returns memory to the allocator; it also runs every `sweep_interval` seconds (60 by
default). The cache sizes and evictions are also exported as [metrics](metrics.md).

The cache survives restarts through snapshots; see [Clustering](clustering.md#restarts-and-snapshots).
