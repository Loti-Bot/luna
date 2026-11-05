"""Builds the gateway traffic each scenario replays.

Every shard gets one file of frames: HELLO first, then everything sent after IDENTIFY. Frames
are written both as plain JSON text and as one zlib-stream (what all three libraries ask for by
default), so the fake server only replays bytes and never becomes the bottleneck.

Record format: u8 kind (1 = text, 2 = binary), u32le length, payload.
"""

from __future__ import annotations

import json
import random
import struct
import sys
import zlib
from pathlib import Path

PORT = 8765
BOT_ID = 900000000000000001
APP_ID = 900000000000000001
EPOCH_MS = 1420070400000
OUT = Path(__file__).parent / "out" / "frames"
TS = "2026-11-04T12:00:00.000000+00:00"


def snowflake(n: int, ms: int = 1_700_000_000_000) -> int:
    return ((ms - EPOCH_MS) << 22) | (n & 0x3FFFFF)


def user(uid: int, i: int) -> dict[str, object]:
    return {
        "id": str(uid),
        "username": f"user{i}",
        "global_name": f"User {i}",
        "discriminator": "0",
        "avatar": f"{i:032x}",
        "public_flags": 0,
        "flags": 0,
        "banner": None,
        "accent_color": None,
        "avatar_decoration_data": None,
        "collectibles": None,
        "primary_guild": None,
        "clan": None,
    }


def member(uid: int, i: int, roles: list[str]) -> dict[str, object]:
    return {
        "user": user(uid, i),
        "roles": roles,
        "joined_at": TS,
        "premium_since": None,
        "deaf": False,
        "mute": False,
        "flags": 0,
        "pending": False,
        "nick": None,
        "avatar": None,
        "banner": None,
        "communication_disabled_until": None,
    }


class Guild:
    def __init__(self, n: int, *, members: int, channels: int, roles: int) -> None:
        self.id = snowflake(n * 1000, 1_600_000_000_000 + n * 997)
        self.channel_ids = [self.id + 1 + c for c in range(channels)]
        self.role_ids = [self.id + 500 + r for r in range(roles)]
        self.member_ids = [snowflake(500_000 + (n * members + m) % 400_000, 1_650_000_000_000) for m in range(members)]
        self.n = n

    def payload(self) -> dict[str, object]:
        gid = str(self.id)
        rng = random.Random(self.n)
        roles = [
            {
                "id": gid,
                "name": "@everyone",
                "permissions": "1071698660929",
                "position": 0,
                "color": 0,
                "colors": {"primary_color": 0, "secondary_color": None, "tertiary_color": None},
                "hoist": False,
                "managed": False,
                "mentionable": False,
                "icon": None,
                "unicode_emoji": None,
                "flags": 0,
                "description": None,
            }
        ] + [
            {
                "id": str(r),
                "name": f"role {k}",
                "permissions": "104324673",
                "position": k + 1,
                "color": rng.randrange(1 << 24),
                "colors": {"primary_color": 0, "secondary_color": None, "tertiary_color": None},
                "hoist": k % 3 == 0,
                "managed": False,
                "mentionable": True,
                "icon": None,
                "unicode_emoji": None,
                "flags": 0,
                "description": None,
            }
            for k, r in enumerate(self.role_ids)
        ]
        channels = [
            {
                "id": str(c),
                "type": 0,
                "name": f"channel-{k}",
                "position": k,
                "permission_overwrites": [{"id": gid, "type": 0, "allow": "0", "deny": "1024"}] if k % 4 == 0 else [],
                "topic": f"topic for channel {k}" if k % 2 else None,
                "nsfw": False,
                "parent_id": None,
                "rate_limit_per_user": 0,
                "last_message_id": None,
                "flags": 0,
                "icon_emoji": None,
                "theme_color": None,
                "version": 0,
            }
            for k, c in enumerate(self.channel_ids)
        ]
        members = [
            member(uid, (self.n * 1000 + m), [str(self.role_ids[m % len(self.role_ids)])] if self.role_ids else [])
            for m, uid in enumerate(self.member_ids)
        ]
        members.append(member(BOT_ID, 0, []) | {"user": {**user(BOT_ID, 0), "username": "bench", "bot": True}})
        return {
            "id": gid,
            "name": f"Guild {self.n}",
            "icon": f"{self.n:032x}",
            "icon_hash": None,
            "splash": None,
            "discovery_splash": None,
            "banner": None,
            "description": None,
            "owner_id": str(self.member_ids[0] if self.member_ids else BOT_ID),
            "region": "deprecated",
            "afk_channel_id": None,
            "afk_timeout": 300,
            "verification_level": 1,
            "default_message_notifications": 1,
            "explicit_content_filter": 2,
            "mfa_level": 0,
            "nsfw_level": 0,
            "nsfw": False,
            "premium_tier": 0,
            "premium_subscription_count": 0,
            "premium_progress_bar_enabled": False,
            "preferred_locale": "en-US",
            "system_channel_id": str(self.channel_ids[0]),
            "system_channel_flags": 0,
            "rules_channel_id": None,
            "public_updates_channel_id": None,
            "safety_alerts_channel_id": None,
            "vanity_url_code": None,
            "max_members": 500000,
            "max_video_channel_users": 25,
            "max_stage_video_channel_users": 50,
            "application_id": None,
            "features": [],
            "hub_type": None,
            "incidents_data": None,
            "home_header": None,
            "latest_onboarding_question_id": None,
            "inventory_settings": None,
            "version": 1700000000000,
            "joined_at": TS,
            "large": False,
            "unavailable": False,
            "lazy": True,
            "member_count": len(members),
            "roles": roles,
            "emojis": [],
            "stickers": [],
            "channels": channels,
            "threads": [],
            "members": members,
            "presences": [],
            "voice_states": [],
            "stage_instances": [],
            "guild_scheduled_events": [],
            "soundboard_sounds": [],
            "embedded_activities": [],
            "activity_instances": [],
        }


class Stream:
    """One shard's frames, numbered as Discord numbers them."""

    def __init__(self) -> None:
        self.frames: list[bytes] = []
        self.seq = 0

    def op(self, op: int, d: object) -> None:
        self.frames.append(json.dumps({"op": op, "d": d, "s": None, "t": None}, separators=(",", ":")).encode())

    def dispatch(self, t: str, d: object) -> None:
        self.seq += 1
        self.frames.append(json.dumps({"op": 0, "t": t, "s": self.seq, "d": d}, separators=(",", ":")).encode())


_msg_counter = 0


def message(guild: Guild, content: str, rng: random.Random) -> dict[str, object]:
    global _msg_counter  # noqa: PLW0603 - see build()
    _msg_counter += 1
    k = rng.randrange(len(guild.member_ids))
    uid = guild.member_ids[k]
    return {
        "type": 0,
        "tts": False,
        "timestamp": TS,
        "pinned": False,
        "nonce": str(_msg_counter),
        "mentions": [],
        "mention_roles": [],
        "mention_everyone": False,
        "member": {k2: v for k2, v in member(uid, k, []).items() if k2 != "user"},
        "id": str(snowflake(_msg_counter, 1_760_000_000_000 + _msg_counter)),
        "flags": 0,
        "embeds": [],
        "edited_timestamp": None,
        "content": content,
        "components": [],
        "channel_type": 0,
        "channel_id": str(guild.channel_ids[rng.randrange(len(guild.channel_ids))]),
        "author": user(uid, k),
        "attachments": [],
        "guild_id": str(guild.id),
    }


CHAT = [
    "lol",
    "anyone up for a game later?",
    "that patch broke everything again",
    "gm",
    "can someone link the rules channel",
    "I think the bot is down?? oh nvm",
    "https://example.com/some/article this is wild",
    "ok who pinged me",
]


def noise(guild: Guild, i: int, rng: random.Random) -> tuple[str, dict[str, object]]:
    uid = guild.member_ids[rng.randrange(len(guild.member_ids))]
    ch = str(guild.channel_ids[rng.randrange(len(guild.channel_ids))])
    match i % 10:
        case 0 | 1 | 2 | 3:
            return "TYPING_START", {
                "user_id": str(uid),
                "timestamp": 1762257600 + i,
                "channel_id": ch,
                "guild_id": str(guild.id),
                "member": member(uid, i, []),
            }
        case 4 | 5 | 6:
            return "PRESENCE_UPDATE", {
                "user": {"id": str(uid)},
                "status": ("online", "idle", "dnd")[i % 3],
                "guild_id": str(guild.id),
                "client_status": {"desktop": "online"},
                "activities": [
                    {"name": "Some Game", "type": 0, "id": "ec0b28a579ecb4bd", "created_at": 1762257600000 + i}
                ],
            }
        case _:
            return "MESSAGE_REACTION_ADD", {
                "user_id": str(uid),
                "type": 0,
                "message_id": str(snowflake(i)),
                "message_author_id": str(guild.member_ids[0]),
                "member": member(uid, i, []),
                "emoji": {"name": "\U0001f44d", "id": None},
                "channel_id": ch,
                "burst": False,
                "guild_id": str(guild.id),
            }


def ready(shard: int, count: int, guilds: list[Guild]) -> dict[str, object]:
    return {
        "v": 10,
        "user": {
            **user(BOT_ID, 0),
            "username": "bench",
            "bot": True,
            "verified": True,
            "mfa_enabled": False,
            "email": None,
        },
        "guilds": [{"id": str(g.id), "unavailable": True} for g in guilds],
        "session_id": f"benchsession{shard}",
        "resume_gateway_url": f"ws://127.0.0.1:{PORT}",
        "shard": [shard, count],
        "application": {"id": str(APP_ID), "flags": 0},
        "private_channels": [],
        "relationships": [],
        "presences": [],
        "guild_join_requests": [],
        "geo_ordered_rtc_regions": ["us-east"],
        "auth": {},
        "user_settings": {},
        "session_type": "normal",
        "_trace": ["bench"],
    }


SCENARIOS: dict[str, dict[str, object]] = {
    # name: shards, guilds, members/channels/roles per guild, the event stream after "!mark"
    "startup-small": {"shards": 1, "guilds": 100, "members": 25, "channels": 10, "roles": 8, "stream": None},
    "startup-large": {"shards": 1, "guilds": 5000, "members": 40, "channels": 15, "roles": 10, "stream": None},
    "shards-16": {"shards": 16, "guilds": 3200, "members": 25, "channels": 10, "roles": 8, "stream": None},
    "messages": {"shards": 1, "guilds": 20, "members": 200, "channels": 10, "roles": 8, "stream": ("chat", 200_000)},
    "noise": {"shards": 1, "guilds": 20, "members": 200, "channels": 10, "roles": 8, "stream": ("noise", 200_000)},
    "commands": {
        "shards": 1, "guilds": 20, "members": 200, "channels": 10, "roles": 8, "stream": ("commands", 100_000)
    },
    "mixed": {"shards": 1, "guilds": 20, "members": 200, "channels": 10, "roles": 8, "stream": ("mixed", 200_000)},
    # run.py --quick: small enough that base and head both fit in one CI job, varied enough that a
    # slowdown in message decoding, prefix commands or ignored events all move the numbers.
    "quick": {"shards": 1, "guilds": 50, "members": 100, "channels": 10, "roles": 8, "stream": ("quick", 60_000)},
}


def build(name: str) -> None:
    global _msg_counter  # noqa: PLW0603
    # Message ids come from this counter; resetting it makes each scenario byte-identical no matter
    # which scenarios were built before it in the same process.
    _msg_counter = 0
    spec = SCENARIOS[name]
    shards = int(spec["shards"])  # pyright: ignore[reportArgumentType]
    guilds = [
        Guild(n, members=int(spec["members"]), channels=int(spec["channels"]), roles=int(spec["roles"]))  # pyright: ignore[reportArgumentType]
        for n in range(int(spec["guilds"]))  # pyright: ignore[reportArgumentType]
    ]
    out = OUT / name
    out.mkdir(parents=True, exist_ok=True)
    rng = random.Random(42)
    for shard in range(shards):
        mine = [g for g in guilds if (g.id >> 22) % shards == shard]
        s = Stream()
        s.op(10, {"heartbeat_interval": 3_600_000, "_trace": ["bench"]})
        s.dispatch("READY", ready(shard, shards, mine))
        for g in mine:
            s.dispatch("GUILD_CREATE", g.payload())
        s.dispatch("MESSAGE_CREATE", message(mine[0], "!mark", rng))
        stream = spec["stream"]
        if stream is not None:
            kind, count = stream  # pyright: ignore[reportGeneralTypeIssues]
            for i in range(count):
                g = mine[i % len(mine)]
                if kind == "chat":
                    s.dispatch("MESSAGE_CREATE", message(g, CHAT[i % len(CHAT)], rng))
                elif kind == "commands":
                    s.dispatch("MESSAGE_CREATE", message(g, "!ping", rng))
                elif kind == "mixed":
                    s.dispatch("MESSAGE_CREATE", message(g, "!ping" if i % 100 == 0 else CHAT[i % len(CHAT)], rng))
                elif kind == "quick" and i % 4 != 0:
                    s.dispatch("MESSAGE_CREATE", message(g, "!ping" if i % 50 == 1 else CHAT[i % len(CHAT)], rng))
                else:
                    t, d = noise(g, i, rng)
                    s.dispatch(t, d)
            s.dispatch("MESSAGE_CREATE", message(mine[0], "!done", rng))
        write(out / f"{shard}.text.bin", [(1, f) for f in s.frames])
        z = zlib.compressobj()
        write(out / f"{shard}.zlib.bin", [(2, z.compress(f) + z.flush(zlib.Z_SYNC_FLUSH)) for f in s.frames])
    meta = {
        "shards": shards,
        "guilds": len(guilds),
        "members": sum(len(g.member_ids) + 1 for g in guilds),
        "channels": sum(len(g.channel_ids) for g in guilds),
        "roles": sum(len(g.role_ids) + 1 for g in guilds),
        "stream": spec["stream"],
        "events": spec["stream"][1] if spec["stream"] else 0,  # pyright: ignore[reportIndexIssue]
        "bytes": sum((out / f"{i}.text.bin").stat().st_size for i in range(shards)),
        "zlib_bytes": sum((out / f"{i}.zlib.bin").stat().st_size for i in range(shards)),
        "channel_id": guilds[0].channel_ids[0],
    }
    (out / "meta.json").write_text(json.dumps(meta))
    print(name, meta, flush=True)


def write(path: Path, frames: list[tuple[int, bytes]]) -> None:
    with path.open("wb") as f:
        for kind, data in frames:
            _ = f.write(struct.pack("<BI", kind, len(data)))
            _ = f.write(data)


if __name__ == "__main__":
    for name in sys.argv[1:] or SCENARIOS:
        build(name)
