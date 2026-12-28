"""Builds the gateway traffic each scenario replays.

Frames are encoded and compressed ahead of time so the fake server never becomes the bottleneck.
Each shard's file starts with HELLO. Record format: u8 kind (1 = text, 2 = binary), u32le length, payload.
"""

from __future__ import annotations

import itertools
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


def snowflake(sequence: int, ms: int = 1_700_000_000_000) -> int:
    return ((ms - EPOCH_MS) << 22) | (sequence & 0x3FFFFF)


def user(user_id: int, index: int) -> dict[str, object]:
    return {
        "id": str(user_id),
        "username": f"user{index}",
        "global_name": f"User {index}",
        "discriminator": "0",
        "avatar": f"{index:032x}",
        "public_flags": 0,
        "flags": 0,
        "banner": None,
        "accent_color": None,
        "avatar_decoration_data": None,
        "collectibles": None,
        "primary_guild": None,
        "clan": None,
    }


def member(user_id: int, index: int, roles: list[str]) -> dict[str, object]:
    return {
        "user": user(user_id, index),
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
    def __init__(self, index: int, *, members: int, channels: int, roles: int) -> None:
        self.id = snowflake(index * 1000, 1_600_000_000_000 + index * 997)
        self.channel_ids = [self.id + 1 + channel_index for channel_index in range(channels)]
        self.role_ids = [self.id + 500 + role_index for role_index in range(roles)]
        self.member_ids = [
            snowflake(500_000 + (index * members + member_index) % 400_000, 1_650_000_000_000)
            for member_index in range(members)
        ]
        self.index = index

    def payload(self) -> dict[str, object]:
        guild_id = str(self.id)
        rng = random.Random(self.index)
        roles = [
            {
                "id": guild_id,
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
                "id": str(role_id),
                "name": f"role {role_index}",
                "permissions": "104324673",
                "position": role_index + 1,
                "color": rng.randrange(1 << 24),
                "colors": {"primary_color": 0, "secondary_color": None, "tertiary_color": None},
                "hoist": role_index % 3 == 0,
                "managed": False,
                "mentionable": True,
                "icon": None,
                "unicode_emoji": None,
                "flags": 0,
                "description": None,
            }
            for role_index, role_id in enumerate(self.role_ids)
        ]
        channels = [
            {
                "id": str(channel_id),
                "type": 0,
                "name": f"channel-{channel_index}",
                "position": channel_index,
                "permission_overwrites": [{"id": guild_id, "type": 0, "allow": "0", "deny": "1024"}]
                if channel_index % 4 == 0
                else [],
                "topic": f"topic for channel {channel_index}" if channel_index % 2 else None,
                "nsfw": False,
                "parent_id": None,
                "rate_limit_per_user": 0,
                "last_message_id": None,
                "flags": 0,
                "icon_emoji": None,
                "theme_color": None,
                "version": 0,
            }
            for channel_index, channel_id in enumerate(self.channel_ids)
        ]
        members = [
            member(
                user_id,
                (self.index * 1000 + member_index),
                [str(self.role_ids[member_index % len(self.role_ids)])] if self.role_ids else [],
            )
            for member_index, user_id in enumerate(self.member_ids)
        ]
        members.append(member(BOT_ID, 0, []) | {"user": {**user(BOT_ID, 0), "username": "bench", "bot": True}})
        return {
            "id": guild_id,
            "name": f"Guild {self.index}",
            "icon": f"{self.index:032x}",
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

    def op(self, op: int, payload: object) -> None:
        self.frames.append(json.dumps({"op": op, "d": payload, "s": None, "t": None}, separators=(",", ":")).encode())

    def dispatch(self, event_name: str, payload: object) -> None:
        self.seq += 1
        self.frames.append(
            json.dumps({"op": 0, "t": event_name, "s": self.seq, "d": payload}, separators=(",", ":")).encode()
        )


_msg_ids = itertools.count(1)


def message(guild: Guild, content: str, rng: random.Random) -> dict[str, object]:
    message_number = next(_msg_ids)
    member_index = rng.randrange(len(guild.member_ids))
    user_id = guild.member_ids[member_index]
    return {
        "type": 0,
        "tts": False,
        "timestamp": TS,
        "pinned": False,
        "nonce": str(message_number),
        "mentions": [],
        "mention_roles": [],
        "mention_everyone": False,
        "member": {key: value for key, value in member(user_id, member_index, []).items() if key != "user"},
        "id": str(snowflake(message_number, 1_760_000_000_000 + message_number)),
        "flags": 0,
        "embeds": [],
        "edited_timestamp": None,
        "content": content,
        "components": [],
        "channel_type": 0,
        "channel_id": str(guild.channel_ids[rng.randrange(len(guild.channel_ids))]),
        "author": user(user_id, member_index),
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


def noise(guild: Guild, index: int, rng: random.Random) -> tuple[str, dict[str, object]]:
    user_id = guild.member_ids[rng.randrange(len(guild.member_ids))]
    channel_id = str(guild.channel_ids[rng.randrange(len(guild.channel_ids))])
    match index % 10:
        case 0 | 1 | 2 | 3:
            return "TYPING_START", {
                "user_id": str(user_id),
                "timestamp": 1762257600 + index,
                "channel_id": channel_id,
                "guild_id": str(guild.id),
                "member": member(user_id, index, []),
            }
        case 4 | 5 | 6:
            return "PRESENCE_UPDATE", {
                "user": {"id": str(user_id)},
                "status": ("online", "idle", "dnd")[index % 3],
                "guild_id": str(guild.id),
                "client_status": {"desktop": "online"},
                "activities": [
                    {"name": "Some Game", "type": 0, "id": "ec0b28a579ecb4bd", "created_at": 1762257600000 + index}
                ],
            }
        case _:
            return "MESSAGE_REACTION_ADD", {
                "user_id": str(user_id),
                "type": 0,
                "message_id": str(snowflake(index)),
                "message_author_id": str(guild.member_ids[0]),
                "member": member(user_id, index, []),
                "emoji": {"name": "\U0001f44d", "id": None},
                "channel_id": channel_id,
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
        "guilds": [{"id": str(guild.id), "unavailable": True} for guild in guilds],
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
    # Members, channels and roles are per guild; "stream" is the (kind, event count) sent after "!mark".
    "startup-small": {"shards": 1, "guilds": 100, "members": 25, "channels": 10, "roles": 8, "stream": None},
    "startup-large": {"shards": 1, "guilds": 5000, "members": 40, "channels": 15, "roles": 10, "stream": None},
    "shards-16": {"shards": 16, "guilds": 3200, "members": 25, "channels": 10, "roles": 8, "stream": None},
    "messages": {"shards": 1, "guilds": 20, "members": 200, "channels": 10, "roles": 8, "stream": ("chat", 200_000)},
    "noise": {"shards": 1, "guilds": 20, "members": 200, "channels": 10, "roles": 8, "stream": ("noise", 200_000)},
    "commands": {
        "shards": 1,
        "guilds": 20,
        "members": 200,
        "channels": 10,
        "roles": 8,
        "stream": ("commands", 100_000),
    },
    "mixed": {"shards": 1, "guilds": 20, "members": 200, "channels": 10, "roles": 8, "stream": ("mixed", 200_000)},
    # Small enough to run base and head in one CI job; mixes messages, commands and ignored events.
    "quick": {"shards": 1, "guilds": 50, "members": 100, "channels": 10, "roles": 8, "stream": ("quick", 60_000)},
}


def stream_event(kind: str, guild: Guild, index: int, rng: random.Random) -> tuple[str, dict[str, object]]:
    if kind == "noise" or (kind == "quick" and index % 4 == 0):
        return noise(guild, index, rng)

    is_ping = kind == "commands" or (kind == "mixed" and index % 100 == 0) or (kind == "quick" and index % 50 == 1)
    content = "!ping" if is_ping else CHAT[index % len(CHAT)]
    return "MESSAGE_CREATE", message(guild, content, rng)


def build(name: str) -> None:
    global _msg_ids  # noqa: PLW0603
    # Restarting the ids keeps a scenario byte-identical whichever ones were built before it.
    _msg_ids = itertools.count(1)
    spec = SCENARIOS[name]
    shards = int(spec["shards"])  # pyright: ignore[reportArgumentType]
    guilds = [
        Guild(index, members=int(spec["members"]), channels=int(spec["channels"]), roles=int(spec["roles"]))  # pyright: ignore[reportArgumentType]
        for index in range(int(spec["guilds"]))  # pyright: ignore[reportArgumentType]
    ]
    scenario_dir = OUT / name
    scenario_dir.mkdir(parents=True, exist_ok=True)
    rng = random.Random(42)

    for shard in range(shards):
        shard_guilds = [guild for guild in guilds if (guild.id >> 22) % shards == shard]
        stream = Stream()
        stream.op(10, {"heartbeat_interval": 3_600_000, "_trace": ["bench"]})
        stream.dispatch("READY", ready(shard, shards, shard_guilds))
        for guild in shard_guilds:
            stream.dispatch("GUILD_CREATE", guild.payload())
        stream.dispatch("MESSAGE_CREATE", message(shard_guilds[0], "!mark", rng))

        if spec["stream"] is not None:
            kind, count = spec["stream"]  # pyright: ignore[reportGeneralTypeIssues]
            for index in range(count):
                event_name, payload = stream_event(kind, shard_guilds[index % len(shard_guilds)], index, rng)
                stream.dispatch(event_name, payload)
            stream.dispatch("MESSAGE_CREATE", message(shard_guilds[0], "!done", rng))

        write(scenario_dir / f"{shard}.text.bin", [(1, frame) for frame in stream.frames])
        compressor = zlib.compressobj()
        write(
            scenario_dir / f"{shard}.zlib.bin",
            [(2, compressor.compress(frame) + compressor.flush(zlib.Z_SYNC_FLUSH)) for frame in stream.frames],
        )

    meta = {
        "shards": shards,
        "guilds": len(guilds),
        "members": sum(len(guild.member_ids) + 1 for guild in guilds),
        "channels": sum(len(guild.channel_ids) for guild in guilds),
        "roles": sum(len(guild.role_ids) + 1 for guild in guilds),
        "stream": spec["stream"],
        "events": spec["stream"][1] if spec["stream"] else 0,  # pyright: ignore[reportIndexIssue]
        "bytes": sum((scenario_dir / f"{shard}.text.bin").stat().st_size for shard in range(shards)),
        "zlib_bytes": sum((scenario_dir / f"{shard}.zlib.bin").stat().st_size for shard in range(shards)),
        "channel_id": guilds[0].channel_ids[0],
    }
    (scenario_dir / "meta.json").write_text(json.dumps(meta))
    print(name, meta, flush=True)


def write(path: Path, frames: list[tuple[int, bytes]]) -> None:
    with path.open("wb") as output:
        for kind, data in frames:
            _ = output.write(struct.pack("<BI", kind, len(data)))
            _ = output.write(data)


if __name__ == "__main__":
    for name in sys.argv[1:] or SCENARIOS:
        build(name)
