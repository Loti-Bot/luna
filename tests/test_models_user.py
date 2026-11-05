from __future__ import annotations

import msgspec

from luna.models import User


def test_user_helpers() -> None:
    user = msgspec.json.decode(b'{"id": "175928847299117063", "username": "nelly"}', type=User, strict=False)
    assert user.display_name == "nelly"
    assert msgspec.structs.replace(user, global_name="Nelly").display_name == "Nelly"
    assert user.mention == "<@175928847299117063>"
    assert user.created_at.year == 2016
    assert user.avatar_url() == f"https://cdn.discordapp.com/embed/avatars/{(user.id >> 22) % 6}.png"
    animated = msgspec.structs.replace(user, avatar="a_abc")
    assert animated.avatar_url(64) == "https://cdn.discordapp.com/avatars/175928847299117063/a_abc.gif?size=64"
    assert msgspec.structs.replace(user, avatar="abc").avatar_url().endswith("/abc.png?size=1024")
