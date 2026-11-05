from __future__ import annotations

import base64
from datetime import UTC, datetime

import msgspec
import pytest

from luna.models import User
from luna.models.base import DISCORD_EPOCH_MS, data_uri, guild_of, snowflake_id, snowflake_time


@pytest.mark.parametrize(
    ("data", "mime"),
    [
        (b"\x89PNG\r\n\x1a\n....", "image/png"),
        (b"\xff\xd8\xff\xe0", "image/jpeg"),
        (b"GIF89a..", "image/gif"),
        (b"GIF87a..", "image/gif"),
        (b"RIFF\x00\x00\x00\x00WEBPVP8 ", "image/webp"),
        (b"OggS\x00", "audio/ogg"),
        (b"ID3\x04", "audio/mpeg"),
        (b"\xff\xfb\x90", "audio/mpeg"),
    ],
)
def test_data_uri_detects_the_type_from_the_signature(data: bytes, mime: str) -> None:
    assert data_uri(data) == f"data:{mime};base64,{base64.b64encode(data).decode()}"


def test_data_uri_needs_a_type_for_unknown_files() -> None:
    with pytest.raises(ValueError, match="content_type"):
        _ = data_uri(b"RIFF\x00\x00\x00\x00WAVE")
    assert data_uri(b"x", "text/plain") == "data:text/plain;base64,eA=="


def test_snowflake_time_counts_from_the_discord_epoch() -> None:
    assert snowflake_time(0) == datetime.fromtimestamp(DISCORD_EPOCH_MS / 1000, tz=UTC)
    # Discord's documented example snowflake.
    assert snowflake_time(175928847299117063) == datetime(2016, 4, 30, 11, 18, 25, 796000, tzinfo=UTC)


def test_snowflake_id_accepts_ids_and_objects_with_one() -> None:
    assert snowflake_id(5) == 5
    assert snowflake_id(User(id=7)) == 7


def test_guild_of_explains_a_missing_guild() -> None:
    assert guild_of(3, "member") == 3
    with pytest.raises(ValueError, match="this member has no guild_id"):
        _ = guild_of(None, "member")


def test_models_omit_defaults_when_encoded() -> None:
    assert msgspec.json.encode(User(id=1, username="u")) == b'{"id":1,"username":"u"}'
