from __future__ import annotations

from datetime import datetime

import msgspec
from msgspec import UNSET, UnsetType

from luna.models.base import Model, Payload
from luna.models.user import User

__all__ = ("GuildTemplate", "GuildTemplateCreatePayload", "GuildTemplateEditPayload")


class GuildTemplate(Model, kw_only=True):
    code: str
    name: str
    source_guild_id: int
    description: str | None = None
    usage_count: int = 0
    creator_id: int | None = None
    creator: User | None = None
    created_at: datetime | None = None
    updated_at: datetime | None = None
    serialized_source_guild: msgspec.Raw | None = None
    is_dirty: bool | None = None


class GuildTemplateCreatePayload(Payload, kw_only=True):
    name: str
    description: str | UnsetType | None = UNSET


class GuildTemplateEditPayload(Payload, kw_only=True):
    name: str | UnsetType = UNSET
    description: str | UnsetType | None = UNSET
