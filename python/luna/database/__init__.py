"""Typed models and queries on a Rust engine, over SQLite, Postgres, Scylla, a JSON file or memory.

::

    from luna.database import Database, Model, PrimaryKey, Table, desc

    class Guild(Model):
        id: PrimaryKey[int]
        prefix: str = "!"
        xp: int = 0

    class Db(Database):
        guilds = Table(Guild)

    db = await Db("sqlite://bot.db").connect(push=True)

    guild = await db.guilds.get_or_create(guild_id)
    await db.guilds.update(guild_id, prefix="?", xp=Guild.xp + 5)
    top = await db.guilds.where(Guild.xp >= 100).order_by(desc(Guild.xp)).limit(10)

Relations (:func:`has_many`, :func:`has_one`, :func:`belongs_to`) connect models and load with
``include``: ``await db.members.where(...).include(Member.warnings, Member.guild)``.

On the class, ``Guild.xp`` is a column: compare it to build conditions, combine them with
``&`` and ``|``, and use :func:`is_in`, :func:`contains`, :func:`not_` and friends for the
rest. Filters follow SQL's null semantics on every backend: ``Guild.note != "x"`` does not
match records whose ``note`` is ``None``.

URLs: ``memory://``, ``json://data/bot.json``, ``sqlite://bot.db``, ``sqlite::memory:``,
``postgres://user:password@host/db``, ``scylla://user:password@host1,host2/keyspace``.
"""

from __future__ import annotations

from luna.database.client import Database, Key, Query, Table
from luna.database.fields import contains, desc, ends_with, equals, is_in, is_none, not_, related, starts_with
from luna.database.model import AutoId, Indexed, Model, PrimaryKey, Unique, belongs_to, has_many, has_one
from luna.errors import (
    DatabaseError,
    DatabaseUnavailable,
    QueryError,
    RecordNotFound,
    SchemaError,
    TransactionClosed,
    TransactionConflict,
    UniqueViolation,
    UnsupportedOperation,
)

__all__ = (
    "AutoId",
    "Database",
    "DatabaseError",
    "DatabaseUnavailable",
    "Indexed",
    "Key",
    "Model",
    "PrimaryKey",
    "Query",
    "QueryError",
    "RecordNotFound",
    "SchemaError",
    "Table",
    "TransactionClosed",
    "TransactionConflict",
    "Unique",
    "UniqueViolation",
    "UnsupportedOperation",
    "belongs_to",
    "contains",
    "desc",
    "ends_with",
    "equals",
    "has_many",
    "has_one",
    "is_in",
    "is_none",
    "not_",
    "related",
    "starts_with",
)
