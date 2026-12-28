"""Model declarations: msgspec structs with a table behind them."""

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


def _take_relations(bases: tuple[type, ...], namespace: dict[str, object]) -> dict[str, _Relation]:
    """Collects inherited and declared relations, giving each declared one an ordinary default."""
    links: dict[str, _Relation] = {}
    for base in bases:
        if inherited := _OPTIONS.get(base):
            links.update(inherited.relations)

    for name, value in list(namespace.items()):
        if not isinstance(value, _Relation):
            continue
        links[name] = value
        # The default is what a relation that was not included reads as.
        namespace[name] = msgspec.field(default_factory=list) if value.kind == "has_many" else None

    return links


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
        links = _take_relations(bases, namespace)
        cls = super().__new__(mcls, name, bases, namespace, kw_only=True, frozen=frozen, rename=rename)

        if any(isinstance(base, ModelMeta) for base in bases):
            _OPTIONS[cls] = _Options(
                table=table or _snake(name),
                primary_key=_names(primary_key),
                unique=tuple(_names(fields) for fields in unique),
                indexes=tuple(_names(fields) for fields in indexes),
                partition_key=_names(partition_key),
                relations=links,
            )

        return cls

    if not TYPE_CHECKING:
        # Fields are slots, so on the class they are member descriptors; hand out columns
        # instead. Instances never go through the metaclass, so attribute access stays native.
        def __getattribute__(cls, name: str) -> object:  # noqa: N805
            value = super().__getattribute__(name)
            if type(value) is not types.MemberDescriptorType:
                return value

            options = _OPTIONS.get(cls)
            if options is not None and name in options.relations:
                return RelationField(cls, name)
            return Column(cls, name)


class Model(msgspec.Struct, metaclass=ModelMeta):
    """Base class for database models. Instances are plain msgspec structs."""


def _unwrap(annotation: object) -> tuple[object, set[_Marker]]:
    markers: set[_Marker] = set()
    while True:
        origin = get_origin(annotation)
        if isinstance(annotation, TypeAliasType):
            annotation = cast("object", annotation.__value__)
        elif isinstance(origin, TypeAliasType):
            # A generic alias such as PrimaryKey[int]: substitute the arguments into its value.
            annotation = cast("object", operator.getitem(origin.__value__, get_args(annotation)))
        elif origin is Annotated:
            args = cast("tuple[object, ...]", get_args(annotation))
            markers.update(marker for marker in args[1:] if isinstance(marker, _Marker))
            annotation = args[0]
        else:
            return annotation, markers


def _literal_kind(values: tuple[object, ...]) -> Kind:
    if all(isinstance(value, bool) for value in values):
        return "bool"
    if all(isinstance(value, int) and not isinstance(value, bool) for value in values):
        return "int"
    if all(isinstance(value, str) for value in values):
        return "text"
    return "json"


def _kind(annotation: object) -> tuple[Kind, bool]:
    """The column kind, and whether it is nullable."""
    origin = get_origin(annotation)
    # Optional[X] still has typing.Union as its origin; X | None has types.UnionType.
    if origin is types.UnionType or origin is typing.Union:  # pyright: ignore[reportDeprecated]
        args = cast("tuple[object, ...]", get_args(annotation))
        members = [member for member in args if member is not types.NoneType]
        nullable = len(members) < len(args)
        if len(members) != 1:
            return "json", nullable

        member, _ = _unwrap(members[0])
        return _kind(member)[0], nullable

    if origin is Literal:
        return _literal_kind(cast("tuple[object, ...]", get_args(annotation))), False
    if not isinstance(annotation, type):
        return "json", False

    for base, kind in _KINDS:
        if issubclass(annotation, base):
            return kind, False
    return "json", False


# Order matters: bool is an int and datetime is a date. ISO dates and times sort in time order as text.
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


def _default(field: msgspec.structs.FieldInfo) -> tuple[bool, object]:
    """Whether there is a default, and the value existing rows get from it when the column is added.
    A ``default_factory`` is called once, so a new ``list[int]`` field can join a table that has rows."""
    default = cast("object", field.default)
    if default is msgspec.NODEFAULT:
        factory = cast("object", field.default_factory)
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


def _field_schema(field: msgspec.structs.FieldInfo, annotation: object, *, auto: bool) -> dict[str, object]:
    kind, nullable = _kind(annotation)
    schema: dict[str, object] = {
        "name": field.name,
        "column": field.encode_name,
        "kind": kind,
        "nullable": nullable,
        "auto": auto,
    }

    has_default, default = _default(field)
    if has_default:
        schema["default"] = default
    return schema


def _columns(cls: type[Model]) -> _Columns:
    if cached := _COLUMNS.get(cls):
        return cached

    options = _options(cls)
    hints = _hints(cls)
    primary = list(options.primary_key)
    unique = [list(names) for names in options.unique]
    indexes = [list(names) for names in options.indexes]
    fields: list[dict[str, object]] = []

    for field in msgspec.structs.fields(cls):
        if field.name in options.relations:
            continue

        annotation, markers = _unwrap(hints[field.name])
        fields.append(_field_schema(field, annotation, auto=_AUTO in markers))

        if _PRIMARY in markers:
            if options.primary_key:
                raise SchemaError(f"{cls.__name__}: use either primary_key= or a PrimaryKey field, not both")
            primary.append(field.name)
        if _UNIQUE in markers:
            unique.append([field.name])
        if _INDEX in markers:
            indexes.append([field.name])

    columns = _Columns(fields, primary, unique, indexes)
    _COLUMNS[cls] = columns
    return columns


def relation_target(cls: type[Model], name: str) -> type[Model]:
    """The model a relation field points at, read from its annotation."""
    annotation, _ = _unwrap(_hints(cls)[name])
    args = cast("tuple[object, ...]", get_args(annotation))
    target = next((candidate for candidate in (*args, annotation) if isinstance(candidate, ModelMeta)), None)
    if target is None:
        raise SchemaError(
            f"{cls.__name__}.{name}: annotate a relation with the model, as list[Warning] or Guild | None"
        )
    return cast("type[Model]", target)


def relations(cls: type[Model]) -> dict[str, type[Model]]:
    """Relation field names and the models they point at."""
    return {name: relation_target(cls, name) for name in _options(cls).relations}


def _relation_schema(cls: type[Model], name: str, link: _Relation, column: str) -> dict[str, object]:
    target = relation_target(cls, name)
    if link.kind == "belongs_to":
        local = link.by
        remote = link.references or primary_key(target)
    else:
        local = link.references or primary_key(cls)
        remote = link.by

    return {
        "name": name,
        "column": column,
        "target": target.__name__,
        "local": list(local),
        "remote": list(remote),
        "many": link.kind == "has_many",
    }


def model_schema(cls: type[Model]) -> dict[str, object]:
    """The JSON description the native engine validates and builds tables from."""
    if cached := _SCHEMAS.get(cls):
        return cached

    options = _options(cls)
    columns = _columns(cls)
    encode_names = {field.name: field.encode_name for field in msgspec.structs.fields(cls)}

    schema: dict[str, object] = {
        "name": cls.__name__,
        "table": options.table,
        "fields": columns.fields,
        "primary_key": columns.primary_key,
        "unique": columns.unique,
        "indexes": columns.indexes,
        "partition_key": list(options.partition_key),
        "relations": [
            _relation_schema(cls, name, link, encode_names[name]) for name, link in options.relations.items()
        ],
    }
    _SCHEMAS[cls] = schema
    return schema


def primary_key(cls: type[Model]) -> tuple[str, ...]:
    return tuple(_columns(cls).primary_key)
