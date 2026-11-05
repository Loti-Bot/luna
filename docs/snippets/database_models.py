"""The model declarations in docs/database.md; tests/test_docs_snippets.py pushes them to memory://."""

from __future__ import annotations

from typing import final

from luna.database import AutoId, Database, Indexed, Model, Table, Unique


# [docs:models]
class Note(Model, unique=[("guild_id", "slug")]):
    id: AutoId = 0  # assigned on create
    guild_id: Indexed[int]
    slug: str
    body: str = ""


class Member(Model, primary_key=("guild_id", "user_id")):
    guild_id: int
    user_id: int
    name: Unique[str]


# [/docs:models]


@final
class Db(Database):
    notes = Table(Note)
    members = Table(Member)
