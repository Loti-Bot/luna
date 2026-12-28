"""Typed models and queries on a Rust engine, over SQLite, Postgres, Scylla, a JSON file or memory."""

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
