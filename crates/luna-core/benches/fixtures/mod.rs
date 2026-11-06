//! Gateway payloads shaped like `bench/gen.py` output, built in memory so no fixture files are
//! committed. Field sets match what Discord sends today, including the nulls a real payload
//! carries, because skipping unknown fields is part of what the cache pays for.

#![allow(dead_code)]

use serde_json::{Value, json};

pub const BOT_ID: u64 = 900_000_000_000_000_001;
const EPOCH_MS: u64 = 1_420_070_400_000;
const TS: &str = "2026-11-04T12:00:00.000000+00:00";
const STATUSES: [&str; 3] = ["online", "idle", "dnd"];

#[must_use]
pub fn snowflake(n: u64, ms: u64) -> u64 {
    ((ms - EPOCH_MS) << 22) | (n & 0x3F_FFFF)
}

fn user(uid: u64, i: u64) -> Value {
    json!({
        "id": uid.to_string(), "username": format!("user{i}"), "global_name": format!("User {i}"),
        "discriminator": "0", "avatar": format!("{i:032x}"), "public_flags": 0, "flags": 0,
        "banner": null, "accent_color": null, "avatar_decoration_data": null, "collectibles": null,
        "primary_guild": null, "clan": null,
    })
}

fn member(uid: u64, i: u64, roles: &[u64]) -> Value {
    json!({
        "user": user(uid, i), "roles": roles.iter().map(u64::to_string).collect::<Vec<_>>(),
        "joined_at": TS, "premium_since": null, "deaf": false, "mute": false, "flags": 0,
        "pending": false, "nick": null, "avatar": null, "banner": null, "communication_disabled_until": null,
    })
}

/// A guild with `members` members, as `gen.py`'s `Guild` builds it.
#[derive(Debug, Clone)]
pub struct Guild {
    pub id: u64,
    pub channel_ids: Vec<u64>,
    pub role_ids: Vec<u64>,
    pub member_ids: Vec<u64>,
}

impl Guild {
    #[must_use]
    pub fn new(n: u64, members: u64, channels: u64, roles: u64) -> Self {
        let id = snowflake(n * 1000, 1_600_000_000_000 + n * 997);
        Self {
            id,
            channel_ids: (0..channels).map(|c| id + 1 + c).collect(),
            role_ids: (0..roles).map(|r| id + 500 + r).collect(),
            // Unique per member so a 100k guild really holds 100k users.
            member_ids: (0..members).map(|m| snowflake(m, 1_650_000_000_000 + n)).collect(),
        }
    }

    #[must_use]
    pub fn create(&self) -> String {
        let gid = self.id.to_string();
        let mut roles = vec![json!({
            "id": gid, "name": "@everyone", "permissions": "1071698660929", "position": 0, "color": 0,
            "colors": {"primary_color": 0, "secondary_color": null, "tertiary_color": null},
            "hoist": false, "managed": false, "mentionable": false, "icon": null, "unicode_emoji": null,
            "flags": 0, "description": null,
        })];
        roles.extend(self.role_ids.iter().enumerate().map(|(k, r)| {
            json!({
                "id": r.to_string(), "name": format!("role {k}"), "permissions": "104324673", "position": k + 1,
                "color": k * 7919, "colors": {"primary_color": 0, "secondary_color": null, "tertiary_color": null},
                "hoist": k % 3 == 0, "managed": false, "mentionable": true, "icon": null, "unicode_emoji": null,
                "flags": 0, "description": null,
            })
        }));
        let channels: Vec<Value> = self
            .channel_ids
            .iter()
            .enumerate()
            .map(|(k, c)| {
                let overwrites = if k % 4 == 0 { json!([{"id": gid, "type": 0, "allow": "0", "deny": "1024"}]) } else { json!([]) };
                json!({
                    "id": c.to_string(), "type": 0, "name": format!("channel-{k}"), "position": k,
                    "permission_overwrites": overwrites, "topic": if k % 2 == 1 { json!(format!("topic for channel {k}")) } else { Value::Null },
                    "nsfw": false, "parent_id": null, "rate_limit_per_user": 0, "last_message_id": null, "flags": 0,
                    "icon_emoji": null, "theme_color": null, "version": 0,
                })
            })
            .collect();
        let mut members: Vec<Value> = self
            .member_ids
            .iter()
            .enumerate()
            .map(|(m, uid)| {
                let roles: Vec<u64> =
                    if self.role_ids.is_empty() { vec![] } else { vec![self.role_ids[m % self.role_ids.len()]] };
                member(*uid, m as u64, &roles)
            })
            .collect();
        let mut bot = member(BOT_ID, 0, &[]);
        bot["user"]["username"] = json!("bench");
        bot["user"]["bot"] = json!(true);
        members.push(bot);
        json!({
            "id": gid, "name": "Bench guild", "icon": format!("{:032x}", self.id), "icon_hash": null,
            "splash": null, "discovery_splash": null, "banner": null, "description": null,
            "owner_id": self.member_ids.first().copied().unwrap_or(BOT_ID).to_string(),
            "region": "deprecated", "afk_channel_id": null, "afk_timeout": 300, "verification_level": 1,
            "default_message_notifications": 1, "explicit_content_filter": 2, "mfa_level": 0, "nsfw_level": 0,
            "nsfw": false, "premium_tier": 0, "premium_subscription_count": 0, "premium_progress_bar_enabled": false,
            "preferred_locale": "en-US", "system_channel_id": self.channel_ids[0].to_string(), "system_channel_flags": 0,
            "rules_channel_id": null, "public_updates_channel_id": null, "safety_alerts_channel_id": null,
            "vanity_url_code": null, "max_members": 500_000, "max_video_channel_users": 25,
            "max_stage_video_channel_users": 50, "application_id": null, "features": [], "hub_type": null,
            "incidents_data": null, "home_header": null, "latest_onboarding_question_id": null,
            "inventory_settings": null, "version": 1_700_000_000_000_u64, "joined_at": TS, "large": true,
            "unavailable": false, "lazy": true, "member_count": members.len(), "roles": roles, "emojis": [],
            "stickers": [], "channels": channels, "threads": [], "members": members, "presences": [],
            "voice_states": [], "stage_instances": [], "guild_scheduled_events": [], "soundboard_sounds": [],
            "embedded_activities": [], "activity_instances": [],
        })
        .to_string()
    }

    /// The `i`th chat message, from a member chosen deterministically.
    #[must_use]
    pub fn message(&self, i: u64, content: &str) -> String {
        let k = (i.wrapping_mul(2_654_435_761)) % self.member_ids.len() as u64;
        let uid = self.member_ids[usize::try_from(k).unwrap()];
        let channel = self.channel_ids[usize::try_from(i % self.channel_ids.len() as u64).unwrap()];
        let mut m = member(uid, k, &[]);
        m.as_object_mut().unwrap().remove("user");
        json!({
            "type": 0, "tts": false, "timestamp": TS, "pinned": false, "nonce": i.to_string(), "mentions": [],
            "mention_roles": [], "mention_everyone": false, "member": m,
            "id": snowflake(i, 1_760_000_000_000 + i).to_string(), "flags": 0, "embeds": [],
            "edited_timestamp": null, "content": content, "components": [], "channel_type": 0,
            "channel_id": channel.to_string(), "author": user(uid, k), "attachments": [],
            "guild_id": self.id.to_string(),
        })
        .to_string()
    }

    #[must_use]
    pub fn presence(&self, i: u64) -> String {
        let uid = self.member_ids[usize::try_from(i % self.member_ids.len() as u64).unwrap()];
        json!({
            "user": {"id": uid.to_string()}, "status": STATUSES[usize::try_from(i % 3).unwrap()],
            "guild_id": self.id.to_string(), "client_status": {"desktop": "online"},
            "activities": [{"name": "Some Game", "type": 0, "id": "ec0b28a579ecb4bd", "created_at": 1_762_257_600_000_u64 + i}],
        })
        .to_string()
    }

    #[must_use]
    pub fn typing(&self, i: u64) -> String {
        let uid = self.member_ids[usize::try_from(i % self.member_ids.len() as u64).unwrap()];
        let channel = self.channel_ids[usize::try_from(i % self.channel_ids.len() as u64).unwrap()];
        json!({
            "user_id": uid.to_string(), "timestamp": 1_762_257_600 + i, "channel_id": channel.to_string(),
            "guild_id": self.id.to_string(), "member": member(uid, i, &[]),
        })
        .to_string()
    }
}

/// Wraps a dispatch body in a gateway frame, the bytes a shard reads off the socket.
#[must_use]
pub fn frame(t: &str, s: u64, d: &str) -> String {
    format!(r#"{{"op":0,"t":"{t}","s":{s},"d":{d}}}"#)
}

#[must_use]
pub const fn chat(i: u64) -> &'static str {
    const CHAT: [&str; 8] = [
        "lol",
        "anyone up for a game later?",
        "that patch broke everything again",
        "gm",
        "can someone link the rules channel",
        "I think the bot is down?? oh nvm",
        "https://example.com/some/article this is wild",
        "ok who pinged me",
    ];
    CHAT[(i % 8) as usize]
}
