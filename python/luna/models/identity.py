"""Application identities and the game stats profile stored on them."""

from __future__ import annotations

import msgspec
from msgspec import UNSET, UnsetType

from luna.models.base import Model, Payload

__all__ = (
    "ApplicationIdentity",
    "DynamicMediaField",
    "DynamicNumberField",
    "DynamicStringField",
    "IdentityProfile",
    "IdentityProfilePayload",
    "PrimaryProfileData",
    "ProfileData",
    "ProfileMedia",
)


class ApplicationIdentity(Model, kw_only=True):
    provider_type: str
    provider_issued_user_id: str
    provider_id: str | None = None
    user_id: int | None = None


class ProfileMedia(Model, kw_only=True):
    """``url`` must be reachable from the public internet: Discord fetches it, not the client."""

    url: str


class PrimaryProfileData(Model, kw_only=True):
    season: str | UnsetType = UNSET
    rank_name: str | UnsetType = UNSET
    rank_image: ProfileMedia | UnsetType = UNSET
    highest_rank: str | UnsetType = UNSET
    highest_rank_image: ProfileMedia | UnsetType = UNSET
    featured_played_character: str | UnsetType = UNSET
    featured_played_character_image: ProfileMedia | UnsetType = UNSET
    playtime_hours: float | UnsetType = UNSET
    total_wins: int | UnsetType = UNSET
    current_period_wins: int | UnsetType = UNSET
    total_games: int | UnsetType = UNSET
    current_period_games: int | UnsetType = UNSET
    total_kills: int | UnsetType = UNSET
    current_period_kills: int | UnsetType = UNSET
    total_assists: int | UnsetType = UNSET
    current_period_assists: int | UnsetType = UNSET
    total_deaths: int | UnsetType = UNSET
    current_period_deaths: int | UnsetType = UNSET


class DynamicStringField(Model, tag_field="type", tag=1, kw_only=True):
    name: str
    value: str


class DynamicNumberField(Model, tag_field="type", tag=2, kw_only=True):
    name: str
    value: float


class DynamicMediaField(Model, tag_field="type", tag=3, kw_only=True):
    name: str
    value: ProfileMedia


class ProfileData(Model, kw_only=True):
    primary: PrimaryProfileData | UnsetType = UNSET
    dynamic: list[DynamicStringField | DynamicNumberField | DynamicMediaField] | UnsetType = UNSET


class IdentityProfile(Model, kw_only=True):
    username: str | None = None
    metadata: msgspec.Raw | None = None
    data: ProfileData | None = None


class IdentityProfilePayload(Payload, kw_only=True):
    """``data`` replaces the stored profile data entirely: send every field you want to keep."""

    username: str | UnsetType = UNSET
    data: ProfileData | UnsetType = UNSET
