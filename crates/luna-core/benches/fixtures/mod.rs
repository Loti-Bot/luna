//! Gateway payloads shaped like `bench/gen.py` output. They carry every field and null Discord
//! sends, because skipping unknown fields is part of what the cache pays for.

#![allow(dead_code)]

use serde_json::{Value, json};

pub const BOT_ID: u64 = 900_000_000_000_000_001;
const EPOCH_MS: u64 = 1_420_070_400_000;
const TIMESTAMP: &str = "2026-11-04T12:00:00.000000+00:00";
const STATUSES: [&str; 3] = ["online", "idle", "dnd"];

#[must_use]
pub fn snowflake(sequence: u64, unix_ms: u64) -> u64 {
    ((unix_ms - EPOCH_MS) << 22) | (sequence & 0x3F_FFFF)
}

fn user(user_id: u64, index: u64) -> Value {
    json!({
        "id": user_id.to_string(), "username": format!("user{index}"), "global_name": format!("User {index}"),
        "discriminator": "0", "avatar": format!("{index:032x}"), "public_flags": 0, "flags": 0,
        "banner": null, "accent_color": null, "avatar_decoration_data": null, "collectibles": null,
        "primary_guild": null, "clan": null,
    })
}

fn member(user_id: u64, index: u64, roles: &[u64]) -> Value {
    json!({
        "user": user(user_id, index), "roles": roles.iter().map(u64::to_string).collect::<Vec<_>>(),
        "joined_at": TIMESTAMP, "premium_since": null, "deaf": false, "mute": false, "flags": 0,
        "pending": false, "nick": null, "avatar": null, "banner": null, "communication_disabled_until": null,
    })
}

#[derive(Debug, Clone)]
pub struct Guild {
    pub id: u64,
    pub channel_ids: Vec<u64>,
    pub role_ids: Vec<u64>,
    pub member_ids: Vec<u64>,
}

impl Guild {
    #[must_use]
    pub fn new(sequence: u64, member_count: u64, channel_count: u64, role_count: u64) -> Self {
        let id = snowflake(sequence * 1000, 1_600_000_000_000 + sequence * 997);
        Self {
            id,
            channel_ids: (0..channel_count).map(|index| id + 1 + index).collect(),
            role_ids: (0..role_count).map(|index| id + 500 + index).collect(),
            // Unique per member so a 100k guild really holds 100k users.
            member_ids: (0..member_count).map(|index| snowflake(index, 1_650_000_000_000 + sequence)).collect(),
        }
    }

    #[must_use]
    pub fn create(&self) -> String {
        let guild_id = self.id.to_string();
        let mut roles = vec![json!({
            "id": guild_id, "name": "@everyone", "permissions": "1071698660929", "position": 0, "color": 0,
            "colors": {"primary_color": 0, "secondary_color": null, "tertiary_color": null},
            "hoist": false, "managed": false, "mentionable": false, "icon": null, "unicode_emoji": null,
            "flags": 0, "description": null,
        })];
        roles.extend(self.role_ids.iter().enumerate().map(|(index, role_id)| {
            json!({
                "id": role_id.to_string(), "name": format!("role {index}"), "permissions": "104324673", "position": index + 1,
                "color": index * 7919, "colors": {"primary_color": 0, "secondary_color": null, "tertiary_color": null},
                "hoist": index % 3 == 0, "managed": false, "mentionable": true, "icon": null, "unicode_emoji": null,
                "flags": 0, "description": null,
            })
        }));

        let channels: Vec<Value> = self
            .channel_ids
            .iter()
            .enumerate()
            .map(|(index, channel_id)| {
                let topic = if index % 2 == 1 { json!(format!("topic for channel {index}")) } else { Value::Null };
                let overwrites = if index % 4 == 0 {
                    json!([{"id": guild_id, "type": 0, "allow": "0", "deny": "1024"}])
                } else {
                    json!([])
                };
                json!({
                    "id": channel_id.to_string(), "type": 0, "name": format!("channel-{index}"), "position": index,
                    "permission_overwrites": overwrites, "topic": topic,
                    "nsfw": false, "parent_id": null, "rate_limit_per_user": 0, "last_message_id": null, "flags": 0,
                    "icon_emoji": null, "theme_color": null, "version": 0,
                })
            })
            .collect();

        let mut members: Vec<Value> = self
            .member_ids
            .iter()
            .enumerate()
            .map(|(index, user_id)| {
                let roles: Vec<u64> =
                    if self.role_ids.is_empty() { vec![] } else { vec![self.role_ids[index % self.role_ids.len()]] };
                member(*user_id, index as u64, &roles)
            })
            .collect();
        let mut bot = member(BOT_ID, 0, &[]);
        bot["user"]["username"] = json!("bench");
        bot["user"]["bot"] = json!(true);
        members.push(bot);

        json!({
            "id": guild_id, "name": "Bench guild", "icon": format!("{:032x}", self.id), "icon_hash": null,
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
            "inventory_settings": null, "version": 1_700_000_000_000_u64, "joined_at": TIMESTAMP, "large": true,
            "unavailable": false, "lazy": true, "member_count": members.len(), "roles": roles, "emojis": [],
            "stickers": [], "channels": channels, "threads": [], "members": members, "presences": [],
            "voice_states": [], "stage_instances": [], "guild_scheduled_events": [], "soundboard_sounds": [],
            "embedded_activities": [], "activity_instances": [],
        })
        .to_string()
    }

    #[must_use]
    pub fn message(&self, index: u64, content: &str) -> String {
        let author_index = index.wrapping_mul(2_654_435_761) % self.member_ids.len() as u64;
        let author_id = self.member_ids[usize::try_from(author_index).unwrap()];
        let channel_id = pick(&self.channel_ids, index);
        let mut author_member = member(author_id, author_index, &[]);
        author_member.as_object_mut().unwrap().remove("user");

        json!({
            "type": 0, "tts": false, "timestamp": TIMESTAMP, "pinned": false, "nonce": index.to_string(), "mentions": [],
            "mention_roles": [], "mention_everyone": false, "member": author_member,
            "id": snowflake(index, 1_760_000_000_000 + index).to_string(), "flags": 0, "embeds": [],
            "edited_timestamp": null, "content": content, "components": [], "channel_type": 0,
            "channel_id": channel_id.to_string(), "author": user(author_id, author_index), "attachments": [],
            "guild_id": self.id.to_string(),
        })
        .to_string()
    }

    #[must_use]
    pub fn presence(&self, index: u64) -> String {
        let user_id = pick(&self.member_ids, index);

        json!({
            "user": {"id": user_id.to_string()}, "status": pick(&STATUSES, index),
            "guild_id": self.id.to_string(), "client_status": {"desktop": "online"},
            "activities": [{"name": "Some Game", "type": 0, "id": "ec0b28a579ecb4bd", "created_at": 1_762_257_600_000_u64 + index}],
        })
        .to_string()
    }

    #[must_use]
    pub fn typing(&self, index: u64) -> String {
        let user_id = pick(&self.member_ids, index);
        let channel_id = pick(&self.channel_ids, index);

        json!({
            "user_id": user_id.to_string(), "timestamp": 1_762_257_600 + index, "channel_id": channel_id.to_string(),
            "guild_id": self.id.to_string(), "member": member(user_id, index, &[]),
        })
        .to_string()
    }
}

fn pick<T: Copy>(choices: &[T], index: u64) -> T {
    choices[usize::try_from(index % choices.len() as u64).unwrap()]
}

#[must_use]
pub fn frame(event: &str, sequence: u64, body: &str) -> String {
    format!(r#"{{"op":0,"t":"{event}","s":{sequence},"d":{body}}}"#)
}

#[must_use]
pub const fn chat(index: u64) -> &'static str {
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
    CHAT[(index % 8) as usize]
}
