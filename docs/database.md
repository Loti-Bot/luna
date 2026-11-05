# Database

`luna.database` stores msgspec models in SQLite, Postgres, Scylla, a JSON file or memory. The
queries are the same on every backend; the Rust engine runs them and fills in what a backend
lacks with the same meaning, or refuses.

```{literalinclude} snippets/database_intro.py
:language: python
:start-after: "# [docs:intro]"
:end-before: "# [/docs:intro]"
```

```{literalinclude} snippets/database_intro.py
:language: python
:start-after: "# [docs:intro-use]"
:end-before: "# [/docs:intro-use]"
:dedent:
```

## Connecting

| URL | Backend |
| --- | --- |
| `memory://` | In process; gone on exit. Good for tests. |
| `json://data/bot.json` | One readable JSON file, rewritten atomically after each change. For small bots. |
| `sqlite://bot.db`, `sqlite::memory:` | A local file in WAL mode. |
| `postgres://user:password@host/db` | Add `?sslmode=verify-full` for TLS. |
| `scylla://user:password@host1,host2/keyspace` | Also `cassandra://`. Options: `tls=true`, `replication_factor=3`. |

`connect(push=True)` or `await db.push()` creates missing tables, columns and indexes. It never
drops or rewrites anything, so a field added later needs a default or `| None`.

## Models

Field types map to columns: `int`, `float`, `bool`, `str`, `bytes`, `datetime`, `UUID`, int and
str enums and `Literal`s. Lists, dicts and nested structs are stored as JSON. `X | None` makes a
column optional.

```{literalinclude} snippets/database_models.py
:language: python
:start-after: "# [docs:models]"
:end-before: "# [/docs:models]"
```

The table name defaults to the class name in snake case; pass `table=` to choose it.

## Reading

On the class, a field is a column. Compare it to build a condition and combine conditions with
`&` and `|`:

```{literalinclude} snippets/database_queries.py
:language: python
:start-after: "# [docs:reading]"
:end-before: "# [/docs:reading]"
:dedent:
```

A query runs when awaited. It also has `.all()`, `.first()`, `.count()` and `.exists()`;
`.order_by(Member.name, desc(Member.xp))`, `.limit(n)` and `.offset(n)` shape it. Results are
ordered by the primary key after `order_by`, so pages never overlap.

`get` reads one record by key: `get(guild_id)`, `get((guild_id, user_id))` for a key over several
fields, or `get(slug="rules")` for a unique field. It returns `None` when there is none;
`get_or_raise` raises `RecordNotFound`.

Conditions follow SQL's rules for `None` on every backend: `Member.nick != "a"` does not match a
member whose `nick` is `None`. Ask for those with `is_none(Member.nick)`.

## Writing

```{literalinclude} snippets/database_queries.py
:language: python
:start-after: "# [docs:writing]"
:end-before: "# [/docs:writing]"
:dedent:
```

`Member.xp + 5`, `- 5`, `* 2` and `/ 2` change the value in the database without reading it
first, so two updates at once both count.

## Relations

```{literalinclude} snippets/database_queries.py
:language: python
:start-after: "# [docs:relations]"
:end-before: "# [/docs:relations]"
```

`has_many` and `has_one` name the other model's fields that hold this model's key. `belongs_to`
names this model's fields that hold the other model's key. `references=` points at fields other
than the primary key. Relations are not stored, and declaring a `Table` for one model registers
every model it links to.

Load them with `include`:

```{literalinclude} snippets/database_queries.py
:language: python
:start-after: "# [docs:include]"
:end-before: "# [/docs:include]"
:dedent:
```

Each included relation is one more query, however many records were loaded: the engine collects
their keys and reads the related records with `IN` in batches of 500. `limit` and `offset` in
`related` count per record. A relation that was not included is an empty list or `None`, and
`save` ignores relation fields.

## Transactions

```{literalinclude} snippets/database_queries.py
:language: python
:start-after: "# [docs:transaction]"
:end-before: "# [/docs:transaction]"
:dedent:
```

The block commits when it ends and rolls back if it raises. On SQLite and Postgres this is a
database transaction. On JSON and memory, the commit raises `TransactionConflict` if another
write changed one of the tables the transaction used; running it again is safe. Scylla has no
transactions and raises `UnsupportedOperation`.

## Backend differences

- **Scylla** only filters by partition key, clustering prefix or an `Indexed` field on the server;
  any other condition reads the table and filters in the engine. Make the field you query by the
  partition key (`partition_key=` on the class) or index it. Writes are lightweight transactions,
  so `create` still fails on a taken key and `Member.xp + 1` is still atomic. Unique constraints
  besides the primary key and `AutoId` are refused. Timestamps keep millisecond precision.
- **Postgres** sequences can skip ids after a failed insert; ids are never reused.
- **SQLite** and **memory** compare `ignore_case` text with ASCII and Unicode case rules
  respectively.

## Errors

All are in `luna.errors` and `luna.database`, under `DatabaseError`: `DatabaseUnavailable`,
`SchemaError`, `QueryError`, `RecordNotFound`, `UniqueViolation` (with `.fields`),
`UnsupportedOperation`, `TransactionConflict` and `TransactionClosed`.
