from __future__ import annotations

import contextlib
import copy
import datetime as dt
import uuid
from collections.abc import AsyncGenerator, Awaitable, Generator, Iterable, Mapping
from typing import Protocol, Self, cast, final, overload, override
from urllib.parse import urlsplit, urlunsplit

import msgspec

from luna._native import DatabaseEngine, DatabaseSession
from luna._native import DatabaseError as _NativeDatabaseError
from luna.database.fields import Change, Column, Condition, Descending, Include, conditions, related
from luna.database.model import Model, model_schema, primary_key, relation_target, relations
from luna.errors import (
    DatabaseUnavailable,
    QueryError,
    RecordNotFound,
    SchemaError,
    UnsupportedOperation,
    database_error,
)

__all__ = ("Database", "Key", "Query", "Table")

type Key = int | str | bytes | uuid.UUID | dt.datetime | tuple[object, ...]
"""A primary key value, or a tuple of them for a key over several fields."""

_encoder = msgspec.json.Encoder()


def _all_of(parts: list[dict[str, object]]) -> dict[str, object]:
    parts = [part for part in parts if part]
    if not parts:
        return {}
    return parts[0] if len(parts) == 1 else {"AND": parts}


def _changes(changes: Mapping[str, object]) -> dict[str, object]:
    return {field: change.encode(field) if isinstance(change, Change) else change for field, change in changes.items()}


class _Runner(Protocol):
    def run(self, request: bytes, /) -> Awaitable[bytes]: ...


async def _call[T](awaitable: Awaitable[T]) -> T:
    try:
        return await awaitable
    except _NativeDatabaseError as error:
        raise database_error(error) from None


def _order(fields: Iterable[object]) -> list[dict[str, str]]:
    order: list[dict[str, str]] = []
    for field in fields:
        if isinstance(field, Descending):
            order.append({field.column.name: "desc"})
        elif isinstance(field, Column):
            order.append({field.name: "asc"})
        else:
            raise QueryError(f"order_by takes fields such as Member.xp or desc(Member.xp), got {field!r}")
    return order


def _include(model: type[Model], relation: object) -> dict[str, object]:
    """Compiles ``Member.warnings`` or ``related(Member.warnings, ...)`` for the engine."""
    include = relation if isinstance(relation, Include) else related(relation)
    if not issubclass(model, include.field.model):
        raise QueryError(f"{include.field!r} is not a relation of {model.__name__}")

    target = relation_target(cast("type[Model]", include.field.model), include.field.name)
    request: dict[str, object] = {"relation": include.field.name}

    if include.conditions:
        request["where"] = _all_of(conditions(include.conditions, target))
    if include.order_by:
        request["order_by"] = _order(include.order_by)
    if include.limit is not None:
        request["take"] = include.limit
    if include.offset:
        request["skip"] = include.offset
    if include.include:
        request["include"] = [_include(target, nested) for nested in include.include]

    return request


@final
class Query[M: Model]:
    """A lazy selection of records. Each method returns a new query; awaiting it runs it.

    ::

        top = await db.members.where(Member.guild_id == guild_id).order_by(desc(Member.xp)).limit(10)
    """

    __slots__: tuple[str, ...] = ("_include", "_order", "_skip", "_table", "_take", "_where")

    _table: Table[M]
    _where: dict[str, object]
    _order: list[dict[str, str]]
    _skip: int
    _take: int | None
    _include: list[dict[str, object]]

    def __init__(
        self,
        table: Table[M],
        *,
        where: dict[str, object] | None = None,
        order: list[dict[str, str]] | None = None,
        skip: int = 0,
        take: int | None = None,
        include: list[dict[str, object]] | None = None,
    ) -> None:
        self._table = table
        self._where = where or {}
        self._order = order or []
        self._skip = skip
        self._take = take
        self._include = include or []

    def _with(
        self,
        *,
        where: dict[str, object] | None = None,
        order: list[dict[str, str]] | None = None,
        skip: int | None = None,
        take: int | None = None,
        include: list[dict[str, object]] | None = None,
    ) -> Query[M]:
        return Query(
            self._table,
            where=self._where if where is None else where,
            order=self._order if order is None else order,
            skip=self._skip if skip is None else skip,
            take=self._take if take is None else take,
            include=self._include if include is None else include,
        )

    def where(self, *conditions_: Condition | bool, **equals: object) -> Query[M]:
        """Keeps records matching every condition (``Member.xp >= 10``) and every
        ``field=value`` pair. Combine conditions with ``&`` and ``|``."""
        pairs = [{field: value} for field, value in equals.items()]
        return self._with(where=_all_of([self._where, *conditions(conditions_, self._table.model), *pairs]))

    def order_by(self, *fields: object) -> Query[M]:
        """Sorts by these fields. Ties fall back to the primary key, so pages never overlap."""
        return self._with(order=_order(fields))

    def limit(self, count: int) -> Query[M]:
        return self._with(take=count)

    def offset(self, count: int) -> Query[M]:
        return self._with(skip=count)

    def include(self, *relations_: object) -> Query[M]:
        """Loads relations onto each record: ``include(Member.guild, Member.warnings)``. Each
        relation costs one more query, however many records there are. Use :func:`related`
        to filter, sort, limit or nest one."""
        return self._with(include=[*self._include, *(_include(self._table.model, relation) for relation in relations_)])

    @override
    def __repr__(self) -> str:
        return f"Query({self._table.model.__name__}, where={self._where!r})"

    def __await__(self) -> Generator[object, None, list[M]]:
        return self.all().__await__()

    async def all(self) -> list[M]:
        raw = await self._table.run(
            "find_many",
            where=self._where,
            order_by=self._order,
            skip=self._skip,
            take=self._take,
            include=self._include or None,
        )
        return self._table.decode_many(raw)

    async def first(self) -> M | None:
        raw = await self._table.run(
            "find_first", where=self._where, order_by=self._order, skip=self._skip, include=self._include or None
        )
        return self._table.decode_maybe(raw)

    async def count(self) -> int:
        self._whole("count")
        return msgspec.json.decode(await self._table.run("count", where=self._where), type=int)

    async def exists(self) -> bool:
        return await self.first() is not None

    async def update(self, **changes: object) -> int:
        """Changes every selected record and returns how many. ``xp=Member.xp + 5`` adds in
        the database, so concurrent updates are not lost."""
        self._whole("update")
        raw = await self._table.run("update_many", where=self._where, data=_changes(changes))
        return msgspec.json.decode(raw, type=int)

    async def delete(self) -> int:
        self._whole("delete")
        return msgspec.json.decode(await self._table.run("delete_many", where=self._where), type=int)

    def _whole(self, op: str) -> None:
        if self._skip or self._take is not None:
            raise QueryError(f"{op}() applies to every matching record; drop limit() and offset()")


class Table[M: Model]:
    """One model's records. Declare it on a :class:`Database` subclass for a typed attribute
    (``db.guilds``), or index the database with the model (``db[Guild]``)."""

    __slots__: tuple[str, ...] = ("_db", "_key", "_many", "_one", "model")

    model: type[M]
    _db: Database | None
    _one: msgspec.json.Decoder[M]
    _many: msgspec.json.Decoder[list[M]]
    _key: tuple[str, ...] | None

    def __init__(self, model: type[M], db: Database | None = None) -> None:
        self.model = model
        self._db = db
        self._key = None
        self._one = msgspec.json.Decoder(model)
        rows: type[list[M]] = list[model]
        self._many = msgspec.json.Decoder(rows)

    @overload
    def __get__(self, instance: None, owner: type[object], /) -> Self: ...
    @overload
    def __get__(self, instance: Database, owner: type[object], /) -> Table[M]: ...
    def __get__(self, instance: Database | None, owner: type[object], /) -> Self | Table[M]:
        return self if instance is None else instance[self.model]

    @override
    def __repr__(self) -> str:
        return f"Table({self.model.__name__})"

    async def run(self, op: str, **args: object) -> bytes:
        if self._db is None:
            raise UnsupportedOperation(f"{self!r} is not bound to a database; use it through a Database instance")

        request: dict[str, object] = {"model": self.model.__name__, "op": op}
        request.update((name, argument) for name, argument in args.items() if argument is not None)

        return await _call(self._db.runner().run(_encoder.encode(request)))

    def decode_many(self, raw: bytes) -> list[M]:
        return self._many.decode(raw)

    def decode_maybe(self, raw: bytes) -> M | None:
        return None if raw == b"null" else self._one.decode(raw)

    def _primary_key(self) -> tuple[str, ...]:
        if self._key is None:
            self._key = primary_key(self.model)
        return self._key

    def _key_of(self, target: M | Key | None, fields: Mapping[str, object]) -> dict[str, object]:
        if target is None:
            if not fields:
                raise QueryError("give the primary key, a record, or field=value pairs")
            return dict(fields)
        if fields:
            raise QueryError("give either a key or field=value pairs, not both")

        key = self._primary_key()
        if isinstance(target, self.model):
            return {name: cast("object", getattr(target, name)) for name in key}

        if isinstance(target, tuple):
            if len(target) != len(key):
                raise QueryError(f"{self.model.__name__}'s key is ({', '.join(key)}); got {len(target)} values")
            return dict(zip(key, target, strict=True))

        if len(key) != 1:
            raise QueryError(f"{self.model.__name__}'s key is ({', '.join(key)}); pass a tuple")
        return {key[0]: target}

    def where(self, *conditions_: Condition | bool, **equals: object) -> Query[M]:
        return Query(self).where(*conditions_, **equals)

    def order_by(self, *fields: object) -> Query[M]:
        return Query(self).order_by(*fields)

    def include(self, *relations_: object) -> Query[M]:
        return Query(self).include(*relations_)

    async def all(self) -> list[M]:
        return await Query(self).all()

    async def count(self) -> int:
        return await Query(self).count()

    async def get(self, key: Key | None = None, /, **fields: object) -> M | None:
        """One record by primary key (``get(guild_id)``), by a key over several fields
        (``get((guild_id, user_id))``) or by unique fields (``get(name="rules")``)."""
        return self.decode_maybe(await self.run("find_unique", where=self._key_of(key, fields)))

    async def get_or_raise(self, key: Key | None = None, /, **fields: object) -> M:
        if (record := await self.get(key, **fields)) is None:
            raise RecordNotFound(f"no {self.model.__name__} record matched", self.model.__name__)
        return record

    async def get_or_create(self, key: Key | None = None, /, **fields: object) -> M:
        """The record with this key, or a new one made from the key and the model's defaults.
        Two concurrent calls never create two records."""
        where = self._key_of(key, fields)
        try:
            record = self.model(**where)
        except TypeError as error:
            raise QueryError(f"{self.model.__name__} needs more than its key to be created: {error}") from None

        return self._one.decode(await self.run("upsert", where=where, create=record, update={}))

    async def create(self, record: M) -> M:
        """Inserts the record and returns it as stored, with an ``AutoId`` filled in.
        Raises :class:`~luna.errors.UniqueViolation` if its key is taken."""
        return self._one.decode(await self.run("create", data=record))

    async def create_many(self, records: Iterable[M], *, skip_duplicates: bool = False) -> int:
        """Inserts every record, or none if a key is taken. ``skip_duplicates`` skips taken keys
        instead. Returns how many were inserted."""
        raw = await self.run("create_many", data=list(records), skip_duplicates=skip_duplicates)
        return msgspec.json.decode(raw, type=int)

    async def save(self, record: M) -> M:
        """Writes every field of the record, inserting it if its key is new."""
        key = self._primary_key()
        links = relations(self.model)
        fields = {
            field: cast("object", getattr(record, field))
            for field in record.__struct_fields__
            if field not in key and field not in links
        }

        raw = await self.run("upsert", where=self._key_of(record, {}), create=record, update=fields)
        return self._one.decode(raw)

    async def update(self, target: M | Key, /, **changes: object) -> M:
        """Changes one record, given by key or as a record, and returns its new state.
        Raises :class:`~luna.errors.RecordNotFound` if it does not exist."""
        raw = await self.run("update", where=self._key_of(target, {}), data=_changes(changes))
        return self._one.decode(raw)

    async def upsert(self, record: M, /, **changes: object) -> M:
        """Applies ``changes`` to the stored record with ``record``'s key, or inserts ``record``."""
        raw = await self.run("upsert", where=self._key_of(record, {}), create=record, update=_changes(changes))
        return self._one.decode(raw)

    async def delete(self, target: M | Key, /) -> bool:
        """Returns whether the record existed."""
        try:
            _ = await self.run("delete", where=self._key_of(target, {}))
        except RecordNotFound:
            return False
        return True


def _redact(url: str) -> str:
    parts = urlsplit(url)
    if parts.password is None:
        return url

    host = parts.netloc.rsplit("@", 1)[1]
    return urlunsplit(parts._replace(netloc=f"{parts.username or ''}:***@{host}"))


class Database:
    """A connection to one database.

    Subclass it with a :class:`Table` per model, or pass ``models=`` and use ``db[Model]``.
    """

    _url: str
    _models: dict[type[Model], None]
    _engine: DatabaseEngine | None
    _session: DatabaseSession | None
    _tables: dict[type[Model], Table[Model]]

    def __init__(self, url: str, *, models: Iterable[type[Model]] = ()) -> None:
        self._url = url
        declared: list[type[Model]] = []
        for klass in reversed(type(self).__mro__):
            declared.extend(
                cast("type[Model]", attr.model)
                for attr in cast("Iterable[object]", klass.__dict__.values())
                if isinstance(attr, Table)
            )
        self._models = dict.fromkeys([*declared, *models])
        self._engine = None
        self._session = None
        self._tables = {}

    @override
    def __repr__(self) -> str:
        state = self._engine.backend if self._engine else "not connected"
        return f"{type(self).__name__}({_redact(self._url)!r}, {state})"

    @property
    def models(self) -> tuple[type[Model], ...]:
        return tuple(self._models)

    @property
    def backend(self) -> str:
        """``"memory"``, ``"json"``, ``"sqlite"``, ``"postgres"`` or ``"scylla"``."""
        return self._connected().backend

    @property
    def in_transaction(self) -> bool:
        return self._session is not None

    def _connected(self) -> DatabaseEngine:
        if self._engine is None:
            raise DatabaseUnavailable("the database is not connected; call connect() or use `async with`")
        return self._engine

    def runner(self) -> _Runner:
        return self._session or self._connected()

    def __getitem__[M: Model](self, model: type[M]) -> Table[M]:
        if (cached := self._tables.get(model)) is not None:
            return cast("Table[M]", cached)
        if model not in self._models:
            raise SchemaError(f"{model.__name__} is not registered; declare a Table for it or pass it in models=")

        table = Table(model, self)
        self._tables[model] = cast("Table[Model]", table)
        return table

    async def connect(self, *, push: bool = False) -> Self:
        """Connects, and with ``push=True`` also creates missing tables and columns."""
        if self._engine is None:
            self._register_related_models()
            schema = _encoder.encode({"models": [model_schema(model) for model in self._models]})
            self._engine = await _call(DatabaseEngine.connect(self._url, schema))

        if push:
            _ = await self.push()
        return self

    def _register_related_models(self) -> None:
        """Adds models reached through a relation, so declaring one Table is enough."""
        pending = list(self._models)
        while pending:
            for target in relations(pending.pop()).values():
                if target not in self._models:
                    self._models[target] = None
                    pending.append(target)

    async def close(self) -> None:
        """Closes the connection pool. A JSON database writes any pending change first."""
        if self._engine is None:
            return

        engine, self._engine = self._engine, None
        await engine.close()

    async def push(self) -> list[str]:
        """Creates missing tables, columns and indexes, like ``prisma db push``. Nothing is
        dropped or altered. Returns a line per change made."""
        return await _call(self._connected().push())

    async def __aenter__(self) -> Self:
        return await self.connect()

    async def __aexit__(self, *_: object) -> None:
        await self.close()

    async def save[M: Model](self, record: M) -> M:
        """Writes every field of the record, inserting it if its key is new."""
        return await self[type(record)].save(record)

    async def delete(self, record: Model) -> bool:
        return await self[type(record)].delete(record)

    @contextlib.asynccontextmanager
    async def transaction(self) -> AsyncGenerator[Self]:
        """Yields a copy of this database whose queries run in one transaction. It commits
        when the block ends and rolls back if the block raises.

        On the JSON and memory backends, the commit raises :class:`~luna.errors.TransactionConflict`
        if another write changed a table the transaction used. Scylla has no transactions.
        """
        if self._session is not None:
            raise UnsupportedOperation("transactions cannot be nested")

        session = await _call(self._connected().begin())
        scoped = copy.copy(self)
        vars(scoped).update(_session=session, _tables={})

        try:
            yield scoped
        except BaseException:
            with contextlib.suppress(_NativeDatabaseError):
                await session.rollback()
            raise

        await _call(session.commit())
