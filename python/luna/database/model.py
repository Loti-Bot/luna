"""Model declarations.

A model is a msgspec struct with a table behind it. Field types map to columns: ``int``,
``float``, ``bool``, ``str``, ``bytes``, ``datetime``, ``UUID``, int and str enums, and
``Literal`` of ints or strings. Anything else (lists, dicts, nested structs) is stored as JSON.
``X | None`` makes the column optional::

    class Warning(Model, unique=[("guild_id", "case")]):
        id: AutoId = 0
        guild_id: Indexed[int]
        case: int
        reason: str | None = None

Keys over several fields go on the class: ``primary_key=("guild_id", "user_id")``.

Relations link models and are loaded with ``.include(...)``; they are never stored::

    class Member(Model, primary_key=("guild_id", "user_id")):
        guild_id: int
        user_id: int
        guild: Guild | None = belongs_to("guild_id")
        warnings: list[Warning] = has_many(("guild_id", "user_id"))

``has_many`` and ``has_one`` name the other model's fields that hold this model's key;
``belongs_to`` names this model's fields that hold the other model's key. ``references=``
picks fields other than the primary key on the side being pointed at. A relation that was not
included is an empty list or ``None``.
"""

from __future__ import annotations

import datetime as dt
import enum
import operator
import re
import types
import typing
import uuid
from collections.abc import Iterable, Sequence
from dataclasses import dataclass
from typing import (
    TYPE_CHECKING,
    Annotated,
    Final,
    Literal,
    TypeAliasType,
    cast,
    dataclass_transform,
    get_args,
    get_origin,
    get_type_hints,
    override,
)

import msgspec

from luna.database.fields import Column, RelationField
from luna.errors import SchemaError

__all__ = (
    "AutoId",
    "Indexed",
    "Model",
    "ModelMeta",
    "PrimaryKey",
    "Unique",
    "belongs_to",
    "has_many",
    "has_one",
    "model_schema",
    "primary_key",
    "relation_target",
    "relations",
)

type Kind = Literal["int", "float", "bool", "text", "bytes", "json", "timestamp", "uuid"]
type FieldNames = str | Sequence[str]


class _Marker:
    __slots__: tuple[str, ...] = ("_name",)

    _name: str

    def __init__(self, name: str) -> None:
        self._name = name

    @override
    def __repr__(self) -> str:
        return self._name


_PRIMARY: Final = _Marker("primary key")
_UNIQUE: Final = _Marker("unique")
_INDEX: Final = _Marker("index")
_AUTO: Final = _Marker("auto")

type PrimaryKey[T] = Annotated[T, _PRIMARY]
type AutoId = Annotated[int, _PRIMARY, _AUTO]
"""An int primary key the database assigns: create records with ``0``. Not available on Scylla."""
type Unique[T] = Annotated[T, _UNIQUE]
type Indexed[T] = Annotated[T, _INDEX]


type RelationKind = Literal["has_many", "has_one", "belongs_to"]


@dataclass(frozen=True, slots=True)
class _Relation:
    kind: RelationKind
    by: tuple[str, ...]
    references: tuple[str, ...]


def has_many[T: Model](by: FieldNames, *, references: FieldNames = ()) -> list[T]:
    """Records of another model whose ``by`` fields hold this record's key: ``list[Warning]``."""
    return cast("list[T]", cast("object", _Relation("has_many", _names(by), _names(references))))


def has_one[T: Model](by: FieldNames, *, references: FieldNames = ()) -> T | None:
    """Like :func:`has_many`, for at most one record: ``Settings | None``."""
    return cast("T | None", cast("object", _Relation("has_one", _names(by), _names(references))))


def belongs_to[T: Model](by: FieldNames, *, references: FieldNames = ()) -> T | None:
    """The record of another model whose key this record's ``by`` fields hold: ``Guild | None``."""
    return cast("T | None", cast("object", _Relation("belongs_to", _names(by), _names(references))))


@dataclass(frozen=True, slots=True)
class _Options:
    table: str
    primary_key: tuple[str, ...]
    unique: tuple[tuple[str, ...], ...]
    indexes: tuple[tuple[str, ...], ...]
    partition_key: tuple[str, ...]
    relations: dict[str, _Relation]


@dataclass(frozen=True, slots=True)
class _Columns:
    fields: list[dict[str, object]]
    primary_key: list[str]
    unique: list[list[str]]
    indexes: list[list[str]]


_OPTIONS: dict[type, _Options] = {}
_COLUMNS: dict[type, _Columns] = {}
_SCHEMAS: dict[type, dict[str, object]] = {}


def _names(spec: FieldNames) -> tuple[str, ...]:
    return (spec,) if isinstance(spec, str) else tuple(spec)


def _snake(name: str) -> str:
    return re.sub(r"(?<=[a-z0-9])(?=[A-Z])", "_", name).lower()


@dataclass_transform(kw_only_default=True, field_specifiers=(msgspec.field,))
class ModelMeta(msgspec.StructMeta):
    """Takes the table options as class keywords. Fields are keyword-only, so required fields
    may follow fields with defaults."""

    def __new__[MM: ModelMeta](  # noqa: PYI019
        mcls: type[MM],
        name: str,
        bases: tuple[type, ...],
        namespace: dict[str, object],
        /,
        *,
        table: str | None = None,
        primary_key: FieldNames = (),
        unique: Iterable[FieldNames] = (),
        indexes: Iterable[FieldNames] = (),
        partition_key: FieldNames = (),
        frozen: bool = False,
        rename: Literal["lower", "upper", "camel", "pascal", "kebab"] | None = None,
    ) -> MM:
        links: dict[str, _Relation] = {}
        for base in bases:
            if inherited := _OPTIONS.get(base):
                links.update(inherited.relations)
        for attr, value in list(namespace.items()):
            if isinstance(value, _Relation):
                links[attr] = value
                # Not included means empty, so the field needs an ordinary default.
                namespace[attr] = msgspec.field(default_factory=list) if value.kind == "has_many" else None
        cls = super().__new__(mcls, name, bases, namespace, kw_only=True, frozen=frozen, rename=rename)
        if any(isinstance(b, ModelMeta) for b in bases):
            _OPTIONS[cls] = _Options(
                table=table or _snake(name),
                primary_key=_names(primary_key),
                unique=tuple(_names(u) for u in unique),
                indexes=tuple(_names(i) for i in indexes),
                partition_key=_names(partition_key),
                relations=links,
            )
        return cls

    if not TYPE_CHECKING:
        # Fields are slots, so on the class they are member descriptors; hand out columns
        # instead. Instances never go through the metaclass, so attribute access stays native.
        def __getattribute__(cls, name: str) -> object:  # noqa: N805
            value = super().__getattribute__(name)
            if type(value) is types.MemberDescriptorType:
                options = _OPTIONS.get(cls)
                if options is not None and name in options.relations:
                    return RelationField(cls, name)
                return Column(cls, name)
            return value


class Model(msgspec.Struct, metaclass=ModelMeta):
    """Base class for database models. Instances are plain msgspec structs."""


def _unwrap(tp: object) -> tuple[object, set[_Marker]]:
    markers: set[_Marker] = set()
    while True:
        origin = get_origin(tp)
        if isinstance(tp, TypeAliasType):
            tp = cast("object", tp.__value__)
        elif isinstance(origin, TypeAliasType):
            # A generic alias such as PrimaryKey[int]: substitute the arguments into its value.
            tp = cast("object", operator.getitem(origin.__value__, get_args(tp)))
        elif origin is Annotated:
            args = cast("tuple[object, ...]", get_args(tp))
            markers.update(m for m in args[1:] if isinstance(m, _Marker))
            tp = args[0]
        else:
            return tp, markers


def _literal_kind(values: tuple[object, ...]) -> Kind:
    if all(isinstance(v, bool) for v in values):
        return "bool"
    if all(isinstance(v, int) and not isinstance(v, bool) for v in values):
        return "int"
    if all(isinstance(v, str) for v in values):
        return "text"
    return "json"


def _kind(tp: object) -> tuple[Kind, bool]:
    origin = get_origin(tp)
    # Optional[X] still has typing.Union as its origin; X | None has types.UnionType.
    if origin is types.UnionType or origin is typing.Union:  # pyright: ignore[reportDeprecated]
        args = cast("tuple[object, ...]", get_args(tp))
        rest = [a for a in args if a is not types.NoneType]
        nullable = len(rest) < len(args)
        if len(rest) == 1:
            return _kind(_unwrap(rest[0])[0])[0], nullable
        return "json", nullable
    if origin is Literal:
        return _literal_kind(cast("tuple[object, ...]", get_args(tp))), False
    if not isinstance(tp, type):
        return "json", False
    for base, kind in _KINDS:
        if issubclass(tp, base):
            return kind, False
    return "json", False


# Order matters: bool is an int and datetime is a date. Dates and times are ISO strings, which
# sort in time order.
_KINDS: tuple[tuple[tuple[type, ...], Kind], ...] = (
    ((bool,), "bool"),
    ((int,), "int"),
    ((float,), "float"),
    ((str,), "text"),
    ((bytes, bytearray), "bytes"),
    ((dt.datetime,), "timestamp"),
    ((dt.date, dt.time), "text"),
    ((uuid.UUID,), "uuid"),
    ((enum.Enum,), "json"),
)


def _default(info: msgspec.structs.FieldInfo) -> tuple[bool, object]:
    """The value existing rows get when the column is added. A ``default_factory`` (such as an empty
    list) counts: it is called once, so a new ``list[int]`` field can join a table that has rows."""
    default = cast("object", info.default)
    if default is msgspec.NODEFAULT:
        factory = cast("object", info.default_factory)
        if factory is msgspec.NODEFAULT or not callable(factory):
            return False, None
        default = factory()
    try:
        return True, msgspec.to_builtins(default)
    except TypeError:
        return False, None


def _options(cls: type[Model]) -> _Options:
    options = _OPTIONS.get(cls)
    if options is None:
        raise SchemaError(f"{cls.__name__} is not a model; subclass luna.database.Model")
    return options


def _hints(cls: type[Model]) -> dict[str, object]:
    return cast("dict[str, object]", get_type_hints(cls, include_extras=True))


def _columns(cls: type[Model]) -> _Columns:
    if cached := _COLUMNS.get(cls):
        return cached
    options = _options(cls)
    hints = _hints(cls)
    primary = list(options.primary_key)
    unique = [list(u) for u in options.unique]
    indexes = [list(i) for i in options.indexes]
    fields: list[dict[str, object]] = []
    for info in msgspec.structs.fields(cls):
        if info.name in options.relations:
            continue
        tp, markers = _unwrap(hints[info.name])
        kind, nullable = _kind(tp)
        entry: dict[str, object] = {
            "name": info.name,
            "column": info.encode_name,
            "kind": kind,
            "nullable": nullable,
            "auto": _AUTO in markers,
        }
        has_default, default = _default(info)
        if has_default:
            entry["default"] = default
        fields.append(entry)
        if _PRIMARY in markers:
            if options.primary_key:
                raise SchemaError(f"{cls.__name__}: use either primary_key= or a PrimaryKey field, not both")
            primary.append(info.name)
        if _UNIQUE in markers:
            unique.append([info.name])
        if _INDEX in markers:
            indexes.append([info.name])
    columns = _Columns(fields, primary, unique, indexes)
    _COLUMNS[cls] = columns
    return columns


def relation_target(cls: type[Model], name: str) -> type[Model]:
    """The model a relation field points at, read from its annotation."""
    tp, _ = _unwrap(_hints(cls)[name])
    args = cast("tuple[object, ...]", get_args(tp))
    target = next((a for a in (*args, tp) if isinstance(a, ModelMeta)), None)
    if target is None:
        raise SchemaError(
            f"{cls.__name__}.{name}: annotate a relation with the model, as list[Warning] or Guild | None"
        )
    return cast("type[Model]", target)


def relations(cls: type[Model]) -> dict[str, type[Model]]:
    """Relation field names and the models they point at."""
    return {name: relation_target(cls, name) for name in _options(cls).relations}


def model_schema(cls: type[Model]) -> dict[str, object]:
    """The JSON description the native engine validates and builds tables from."""
    if cached := _SCHEMAS.get(cls):
        return cached
    options = _options(cls)
    columns = _columns(cls)
    encode_names = {f.name: f.encode_name for f in msgspec.structs.fields(cls)}
    links: list[dict[str, object]] = []
    for name, link in options.relations.items():
        target = relation_target(cls, name)
        if link.kind == "belongs_to":
            local, remote = link.by, link.references or tuple(_columns(target).primary_key)
        else:
            local, remote = link.references or tuple(columns.primary_key), link.by
        links.append(
            {
                "name": name,
                "column": encode_names[name],
                "target": target.__name__,
                "local": list(local),
                "remote": list(remote),
                "many": link.kind == "has_many",
            }
        )
    schema: dict[str, object] = {
        "name": cls.__name__,
        "table": options.table,
        "fields": columns.fields,
        "primary_key": columns.primary_key,
        "unique": columns.unique,
        "indexes": columns.indexes,
        "partition_key": list(options.partition_key),
        "relations": links,
    }
    _SCHEMAS[cls] = schema
    return schema


def primary_key(cls: type[Model]) -> tuple[str, ...]:
    """The primary key's field names."""
    return tuple(_columns(cls).primary_key)
