//! Gateway payload shapes, parsed only far enough to fill the cache.

use std::fmt;

use serde::Deserialize;
use serde::de::{self, Deserializer, IgnoredAny, Visitor};

use super::models::{self, CompactString, Id, ImageHash, parse_timestamp};

/// Sent by Discord as a string but accepted as a number too.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Snowflake(pub u64);

impl Snowflake {
    fn id(self) -> Option<Id> {
        Id::new(self.0)
    }
}

impl<'de> Deserialize<'de> for Snowflake {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct SnowflakeVisitor;

        impl Visitor<'_> for SnowflakeVisitor {
            type Value = Snowflake;

            fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
                formatter.write_str("a snowflake")
            }

            fn visit_u64<E: de::Error>(self, id: u64) -> Result<Snowflake, E> {
                Ok(Snowflake(id))
            }

            fn visit_i64<E: de::Error>(self, id: i64) -> Result<Snowflake, E> {
                u64::try_from(id).map(Snowflake).map_err(E::custom)
            }

            fn visit_str<E: de::Error>(self, id: &str) -> Result<Snowflake, E> {
                id.parse().map(Snowflake).map_err(E::custom)
            }
        }

        deserializer.deserialize_any(SnowflakeVisitor)
    }
}

fn raw_ids(snowflakes: Option<Vec<Snowflake>>) -> Box<[u64]> {
    snowflakes.unwrap_or_default().into_iter().map(|snowflake| snowflake.0).collect()
}

/// Parses an optional string field straight from the JSON text, so it never gets a `String` of its own.
struct Parsed<T>(fn(&str) -> Option<T>);

impl<'de, T> Visitor<'de> for Parsed<T> {
    type Value = Option<T>;

    fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("a string or null")
    }

    fn visit_str<E: de::Error>(self, text: &str) -> Result<Option<T>, E> {
        Ok((self.0)(text))
    }

    fn visit_none<E: de::Error>(self) -> Result<Option<T>, E> {
        Ok(None)
    }

    fn visit_unit<E: de::Error>(self) -> Result<Option<T>, E> {
        Ok(None)
    }

    fn visit_some<D: Deserializer<'de>>(self, deserializer: D) -> Result<Option<T>, D::Error> {
        deserializer.deserialize_str(self)
    }
}

fn image_hash<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Option<ImageHash>, D::Error> {
    deserializer.deserialize_option(Parsed(|text| Some(ImageHash::parse(text))))
}

fn timestamp<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Option<i64>, D::Error> {
    deserializer.deserialize_option(Parsed(parse_timestamp))
}

fn discriminator<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Option<u16>, D::Error> {
    deserializer.deserialize_option(Parsed(|text| text.parse().ok()))
}

#[derive(Debug, Deserialize)]
pub struct WireUser {
    pub id: Snowflake,
    #[serde(default)]
    pub username: CompactString,
    pub global_name: Option<CompactString>,
    #[serde(default, deserialize_with = "discriminator")]
    pub discriminator: Option<u16>,
    #[serde(default, deserialize_with = "image_hash")]
    pub avatar: Option<ImageHash>,
    #[serde(default)]
    pub bot: bool,
    #[serde(default)]
    pub system: bool,
    #[serde(default)]
    pub public_flags: u32,
}

impl WireUser {
    #[must_use]
    pub fn into_model(self) -> models::User {
        models::User {
            id: self.id.0,
            avatar: self.avatar,
            username: self.username,
            global_name: self.global_name,
            discriminator: self.discriminator.unwrap_or(0),
            bot: self.bot,
            system: self.system,
            public_flags: self.public_flags,
        }
    }
}

#[derive(Debug, Deserialize)]
pub struct WireOverwrite {
    pub id: Snowflake,
    #[serde(rename = "type")]
    pub kind: u8,
    pub allow: Snowflake,
    pub deny: Snowflake,
}

#[derive(Debug, Deserialize)]
pub struct WireChannel {
    pub id: Snowflake,
    pub guild_id: Option<Snowflake>,
    #[serde(rename = "type")]
    pub kind: u8,
    pub name: Option<CompactString>,
    pub position: Option<i32>,
    pub parent_id: Option<Snowflake>,
    pub topic: Option<String>,
    #[serde(default)]
    pub nsfw: bool,
    pub rate_limit_per_user: Option<u32>,
    pub owner_id: Option<Snowflake>,
    pub permission_overwrites: Option<Vec<WireOverwrite>>,
}

impl WireChannel {
    #[must_use]
    pub fn into_model(self, guild_id: Option<u64>) -> models::Channel {
        models::Channel {
            id: self.id.0,
            guild_id: self.guild_id.and_then(Snowflake::id).or(guild_id.and_then(Id::new)),
            kind: self.kind,
            name: self.name,
            position: self.position.unwrap_or(0),
            parent_id: self.parent_id.and_then(Snowflake::id),
            topic: self.topic.map(String::into_boxed_str),
            nsfw: self.nsfw,
            rate_limit_per_user: self.rate_limit_per_user.unwrap_or(0),
            owner_id: self.owner_id.and_then(Snowflake::id),
            overwrites: self
                .permission_overwrites
                .unwrap_or_default()
                .into_iter()
                .map(|overwrite| models::Overwrite {
                    id: overwrite.id.0,
                    kind: overwrite.kind,
                    allow: overwrite.allow.0,
                    deny: overwrite.deny.0,
                })
                .collect(),
        }
    }
}

#[derive(Debug, Deserialize)]
pub struct WireRole {
    pub id: Snowflake,
    pub name: CompactString,
    #[serde(default)]
    pub color: u32,
    #[serde(default)]
    pub position: i32,
    pub permissions: Snowflake,
    #[serde(default)]
    pub hoist: bool,
    #[serde(default)]
    pub managed: bool,
    #[serde(default)]
    pub mentionable: bool,
    #[serde(default, deserialize_with = "image_hash")]
    pub icon: Option<ImageHash>,
}

impl WireRole {
    #[must_use]
    pub fn into_model(self, guild_id: u64) -> models::Role {
        models::Role {
            id: self.id.0,
            guild_id,
            icon: self.icon,
            name: self.name,
            color: self.color,
            position: self.position,
            permissions: self.permissions.0,
            hoist: self.hoist,
            managed: self.managed,
            mentionable: self.mentionable,
        }
    }
}

#[derive(Debug, Deserialize)]
pub struct WireEmoji {
    pub id: Option<Snowflake>,
    pub name: Option<CompactString>,
    #[serde(default)]
    pub animated: bool,
    #[serde(default = "default_true")]
    pub available: bool,
    #[serde(default)]
    pub managed: bool,
    pub roles: Option<Vec<Snowflake>>,
}

const fn default_true() -> bool {
    true
}

impl WireEmoji {
    #[must_use]
    pub fn into_model(self, guild_id: u64) -> Option<models::Emoji> {
        Some(models::Emoji {
            id: self.id?.0,
            guild_id,
            name: self.name.unwrap_or_default(),
            animated: self.animated,
            available: self.available,
            managed: self.managed,
            roles: raw_ids(self.roles),
        })
    }
}

#[derive(Debug, Deserialize)]
pub struct WireMember {
    pub user: Option<WireUser>,
    pub guild_id: Option<Snowflake>,
    pub nick: Option<CompactString>,
    #[serde(default, deserialize_with = "image_hash")]
    pub avatar: Option<ImageHash>,
    pub roles: Option<Vec<Snowflake>>,
    #[serde(default, deserialize_with = "timestamp")]
    pub joined_at: Option<i64>,
    #[serde(default, deserialize_with = "timestamp")]
    pub premium_since: Option<i64>,
    #[serde(default, deserialize_with = "timestamp")]
    pub communication_disabled_until: Option<i64>,
    #[serde(default)]
    pub flags: u32,
    #[serde(default)]
    pub pending: bool,
}

impl WireMember {
    /// `user_id` is used when the payload omits `user`.
    #[must_use]
    pub fn into_model(self, guild_id: u64, user_id: Option<u64>) -> Option<(models::Member, Option<models::User>)> {
        let user = self.user.map(WireUser::into_model);
        let user_id = user.as_ref().map(|user| user.id).or(user_id)?;

        let member = models::Member {
            guild_id: self.guild_id.map_or(guild_id, |id| id.0),
            user_id,
            avatar: self.avatar,
            joined_at: self.joined_at,
            premium_since: self.premium_since,
            communication_disabled_until: self.communication_disabled_until,
            nick: self.nick,
            roles: raw_ids(self.roles),
            flags: self.flags,
            pending: self.pending,
        };

        Some((member, user))
    }
}

#[derive(Debug, Deserialize)]
pub struct WireMessage {
    pub id: Snowflake,
    pub channel_id: Snowflake,
    pub guild_id: Option<Snowflake>,
    pub author: Option<WireUser>,
    pub member: Option<WireMember>,
    pub content: Option<String>,
    #[serde(default, deserialize_with = "timestamp")]
    pub edited_timestamp: Option<i64>,
    #[serde(rename = "type")]
    pub kind: Option<u8>,
    pub flags: Option<u32>,
    pub pinned: Option<bool>,
    pub tts: Option<bool>,
    pub mention_everyone: Option<bool>,
    pub webhook_id: Option<Snowflake>,
    pub attachments: Option<Vec<IgnoredAny>>,
    pub embeds: Option<Vec<IgnoredAny>>,
}

fn count(entries: Option<&Vec<IgnoredAny>>) -> Option<u16> {
    entries.map(|entries| u16::try_from(entries.len()).unwrap_or(u16::MAX))
}

impl WireMessage {
    /// Applies the fields present in this payload over `base`, so partial updates keep the rest.
    #[must_use]
    pub fn merge(&self, base: Option<&models::Message>, keep_content: bool) -> Option<models::Message> {
        let author_id = self.author.as_ref().map(|author| author.id.0).or(base.map(|base| base.author_id))?;
        let content = if keep_content {
            self.content
                .as_deref()
                .map(Into::into)
                .or_else(|| base.map(|base| base.content.clone()))
                .unwrap_or_default()
        } else {
            Box::default()
        };

        Some(models::Message {
            id: self.id.0,
            channel_id: self.channel_id.0,
            guild_id: self.guild_id.and_then(Snowflake::id).or(base.and_then(|base| base.guild_id)),
            author_id,
            content,
            edited_at: self.edited_timestamp.or(base.and_then(|base| base.edited_at)),
            kind: self.kind.or(base.map(|base| base.kind)).unwrap_or(0),
            flags: self.flags.or(base.map(|base| base.flags)).unwrap_or(0),
            pinned: self.pinned.or(base.map(|base| base.pinned)).unwrap_or(false),
            tts: self.tts.or(base.map(|base| base.tts)).unwrap_or(false),
            mention_everyone: self.mention_everyone.or(base.map(|base| base.mention_everyone)).unwrap_or(false),
            webhook_id: self.webhook_id.and_then(Snowflake::id).or(base.and_then(|base| base.webhook_id)),
            attachment_count: count(self.attachments.as_ref()).or(base.map(|base| base.attachment_count)).unwrap_or(0),
            embed_count: count(self.embeds.as_ref()).or(base.map(|base| base.embed_count)).unwrap_or(0),
        })
    }
}

#[derive(Debug, Deserialize)]
pub struct WireVoiceState {
    pub guild_id: Option<Snowflake>,
    pub channel_id: Option<Snowflake>,
    pub user_id: Snowflake,
    #[serde(default)]
    pub session_id: String,
    #[serde(default)]
    pub self_mute: bool,
    #[serde(default)]
    pub self_deaf: bool,
    #[serde(default)]
    pub mute: bool,
    #[serde(default)]
    pub deaf: bool,
    #[serde(default)]
    pub self_stream: bool,
    #[serde(default)]
    pub self_video: bool,
    #[serde(default)]
    pub suppress: bool,
    pub member: Option<WireMember>,
}

impl WireVoiceState {
    #[must_use]
    pub fn to_model(&self, guild_id: u64) -> models::VoiceState {
        models::VoiceState {
            guild_id: self.guild_id.map_or(guild_id, |id| id.0),
            user_id: self.user_id.0,
            channel_id: self.channel_id.and_then(Snowflake::id),
            session_id: self.session_id.as_str().into(),
            self_mute: self.self_mute,
            self_deaf: self.self_deaf,
            mute: self.mute,
            deaf: self.deaf,
            self_stream: self.self_stream,
            self_video: self.self_video,
            suppress: self.suppress,
        }
    }
}

#[derive(Debug, Deserialize)]
pub struct WireGuild {
    pub id: Snowflake,
    pub name: Option<CompactString>,
    #[serde(default, deserialize_with = "image_hash")]
    pub icon: Option<ImageHash>,
    pub owner_id: Option<Snowflake>,
    pub member_count: Option<u32>,
    pub premium_tier: Option<u8>,
    pub unavailable: Option<bool>,
    pub large: Option<bool>,
    pub features: Option<Box<[CompactString]>>,
    pub preferred_locale: Option<CompactString>,
    pub channels: Option<Vec<WireChannel>>,
    pub threads: Option<Vec<WireChannel>>,
    pub roles: Option<Vec<WireRole>>,
    pub emojis: Option<Vec<WireEmoji>>,
    pub members: Option<Vec<WireMember>>,
    pub voice_states: Option<Vec<WireVoiceState>>,
}

impl WireGuild {
    #[must_use]
    pub fn guild(&self, base: Option<&models::Guild>) -> models::Guild {
        models::Guild {
            id: self.id.0,
            name: self.name.clone().or_else(|| base.map(|base| base.name.clone())).unwrap_or_default(),
            icon: self.icon.clone().or_else(|| base.and_then(|base| base.icon.clone())),
            owner_id: self.owner_id.map(|id| id.0).or(base.map(|base| base.owner_id)).unwrap_or(0),
            member_count: self.member_count.or(base.map(|base| base.member_count)).unwrap_or(0),
            premium_tier: self.premium_tier.or(base.map(|base| base.premium_tier)).unwrap_or(0),
            unavailable: self.unavailable.unwrap_or(false),
            large: self.large.or(base.map(|base| base.large)).unwrap_or(false),
            features: self.features.clone().or_else(|| base.map(|base| base.features.clone())).unwrap_or_default(),
            preferred_locale: self
                .preferred_locale
                .clone()
                .or_else(|| base.map(|base| base.preferred_locale.clone()))
                .unwrap_or_default(),
        }
    }
}

#[derive(Debug, Deserialize)]
pub struct Ready {
    pub user: WireUser,
}

#[derive(Debug, Deserialize)]
pub struct GuildDelete {
    pub id: Snowflake,
    pub unavailable: Option<bool>,
}

#[derive(Debug, Deserialize)]
pub struct IdOnly {
    pub id: Snowflake,
}

#[derive(Debug, Deserialize)]
pub struct RoleEvent {
    pub guild_id: Snowflake,
    pub role: WireRole,
}

#[derive(Debug, Deserialize)]
pub struct RoleDelete {
    pub guild_id: Snowflake,
    pub role_id: Snowflake,
}

#[derive(Debug, Deserialize)]
pub struct MemberRemove {
    pub guild_id: Snowflake,
    pub user: IdOnly,
}

#[derive(Debug, Deserialize)]
pub struct MembersChunk {
    pub guild_id: Snowflake,
    pub members: Vec<WireMember>,
}

#[derive(Debug, Deserialize)]
pub struct EmojisUpdate {
    pub guild_id: Snowflake,
    pub emojis: Vec<WireEmoji>,
}

#[derive(Debug, Deserialize)]
pub struct MessageDelete {
    pub id: Snowflake,
    pub channel_id: Snowflake,
}

#[derive(Debug, Deserialize)]
pub struct MessageDeleteBulk {
    pub ids: Vec<Snowflake>,
    pub channel_id: Snowflake,
}
