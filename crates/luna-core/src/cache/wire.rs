//! Gateway payload shapes, parsed only far enough to fill the cache.

use std::fmt;

use serde::de::{self, Deserializer, IgnoredAny, Visitor};
use serde::Deserialize;

use super::models::{self, CompactString, Id, ImageHash, parse_timestamp};

/// A snowflake, sent by Discord as a string but accepted as a number too.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Sf(pub u64);

impl<'de> Deserialize<'de> for Sf {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        struct V;
        impl Visitor<'_> for V {
            type Value = Sf;
            fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str("a snowflake")
            }
            fn visit_u64<E: de::Error>(self, v: u64) -> Result<Sf, E> {
                Ok(Sf(v))
            }
            fn visit_i64<E: de::Error>(self, v: i64) -> Result<Sf, E> {
                u64::try_from(v).map(Sf).map_err(E::custom)
            }
            fn visit_str<E: de::Error>(self, v: &str) -> Result<Sf, E> {
                v.parse().map(Sf).map_err(E::custom)
            }
        }
        d.deserialize_any(V)
    }
}

fn sfs(v: Option<Vec<Sf>>) -> Box<[u64]> {
    v.unwrap_or_default().into_iter().map(|s| s.0).collect()
}

impl Sf {
    fn id(self) -> Option<Id> {
        Id::new(self.0)
    }
}

fn boxed(s: Option<String>) -> Option<Box<str>> {
    s.map(String::into_boxed_str)
}

/// Parses an optional string field straight from the JSON text, so image hashes, timestamps
/// and discriminators never get a `String` of their own.
struct Parsed<T>(fn(&str) -> Option<T>);

impl<'de, T> Visitor<'de> for Parsed<T> {
    type Value = Option<T>;
    fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("a string or null")
    }
    fn visit_str<E: de::Error>(self, v: &str) -> Result<Option<T>, E> {
        Ok((self.0)(v))
    }
    fn visit_none<E: de::Error>(self) -> Result<Option<T>, E> {
        Ok(None)
    }
    fn visit_unit<E: de::Error>(self) -> Result<Option<T>, E> {
        Ok(None)
    }
    fn visit_some<D: Deserializer<'de>>(self, d: D) -> Result<Option<T>, D::Error> {
        d.deserialize_str(self)
    }
}

fn image<'de, D: Deserializer<'de>>(d: D) -> Result<Option<ImageHash>, D::Error> {
    d.deserialize_option(Parsed(|s| Some(ImageHash::parse(s))))
}

fn ts<'de, D: Deserializer<'de>>(d: D) -> Result<Option<i64>, D::Error> {
    d.deserialize_option(Parsed(parse_timestamp))
}

fn discriminator<'de, D: Deserializer<'de>>(d: D) -> Result<Option<u16>, D::Error> {
    d.deserialize_option(Parsed(|s| s.parse().ok()))
}

#[derive(Debug, Deserialize)]
pub struct WireUser {
    pub id: Sf,
    #[serde(default)]
    pub username: CompactString,
    pub global_name: Option<CompactString>,
    #[serde(default, deserialize_with = "discriminator")]
    pub discriminator: Option<u16>,
    #[serde(default, deserialize_with = "image")]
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
    pub id: Sf,
    #[serde(rename = "type")]
    pub kind: u8,
    pub allow: Sf,
    pub deny: Sf,
}

#[derive(Debug, Deserialize)]
pub struct WireChannel {
    pub id: Sf,
    pub guild_id: Option<Sf>,
    #[serde(rename = "type")]
    pub kind: u8,
    pub name: Option<CompactString>,
    pub position: Option<i32>,
    pub parent_id: Option<Sf>,
    pub topic: Option<String>,
    #[serde(default)]
    pub nsfw: bool,
    pub rate_limit_per_user: Option<u32>,
    pub owner_id: Option<Sf>,
    pub permission_overwrites: Option<Vec<WireOverwrite>>,
}

impl WireChannel {
    #[must_use]
    pub fn into_model(self, guild_id: Option<u64>) -> models::Channel {
        models::Channel {
            id: self.id.0,
            guild_id: self.guild_id.and_then(Sf::id).or(guild_id.and_then(Id::new)),
            kind: self.kind,
            name: self.name,
            position: self.position.unwrap_or(0),
            parent_id: self.parent_id.and_then(Sf::id),
            topic: boxed(self.topic),
            nsfw: self.nsfw,
            rate_limit_per_user: self.rate_limit_per_user.unwrap_or(0),
            owner_id: self.owner_id.and_then(Sf::id),
            overwrites: self
                .permission_overwrites
                .unwrap_or_default()
                .into_iter()
                .map(|o| models::Overwrite { id: o.id.0, kind: o.kind, allow: o.allow.0, deny: o.deny.0 })
                .collect(),
        }
    }
}

#[derive(Debug, Deserialize)]
pub struct WireRole {
    pub id: Sf,
    pub name: CompactString,
    #[serde(default)]
    pub color: u32,
    #[serde(default)]
    pub position: i32,
    pub permissions: Sf,
    #[serde(default)]
    pub hoist: bool,
    #[serde(default)]
    pub managed: bool,
    #[serde(default)]
    pub mentionable: bool,
    #[serde(default, deserialize_with = "image")]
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
    pub id: Option<Sf>,
    pub name: Option<CompactString>,
    #[serde(default)]
    pub animated: bool,
    #[serde(default = "yes")]
    pub available: bool,
    #[serde(default)]
    pub managed: bool,
    pub roles: Option<Vec<Sf>>,
}

const fn yes() -> bool {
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
            roles: sfs(self.roles),
        })
    }
}

#[derive(Debug, Deserialize)]
pub struct WireMember {
    pub user: Option<WireUser>,
    pub guild_id: Option<Sf>,
    pub nick: Option<CompactString>,
    #[serde(default, deserialize_with = "image")]
    pub avatar: Option<ImageHash>,
    pub roles: Option<Vec<Sf>>,
    #[serde(default, deserialize_with = "ts")]
    pub joined_at: Option<i64>,
    #[serde(default, deserialize_with = "ts")]
    pub premium_since: Option<i64>,
    #[serde(default, deserialize_with = "ts")]
    pub communication_disabled_until: Option<i64>,
    #[serde(default)]
    pub flags: u32,
    #[serde(default)]
    pub pending: bool,
}

impl WireMember {
    /// Splits into the member and its user. `user_id` is used when the payload omits `user`.
    #[must_use]
    pub fn into_model(self, guild_id: u64, user_id: Option<u64>) -> Option<(models::Member, Option<models::User>)> {
        let user = self.user.map(WireUser::into_model);
        let user_id = user.as_ref().map(|u| u.id).or(user_id)?;
        let member = models::Member {
            guild_id: self.guild_id.map_or(guild_id, |g| g.0),
            user_id,
            avatar: self.avatar,
            joined_at: self.joined_at,
            premium_since: self.premium_since,
            communication_disabled_until: self.communication_disabled_until,
            nick: self.nick,
            roles: sfs(self.roles),
            flags: self.flags,
            pending: self.pending,
        };
        Some((member, user))
    }
}

#[derive(Debug, Deserialize)]
pub struct WireMessage {
    pub id: Sf,
    pub channel_id: Sf,
    pub guild_id: Option<Sf>,
    pub author: Option<WireUser>,
    pub member: Option<WireMember>,
    pub content: Option<String>,
    #[serde(default, deserialize_with = "ts")]
    pub edited_timestamp: Option<i64>,
    #[serde(rename = "type")]
    pub kind: Option<u8>,
    pub flags: Option<u32>,
    pub pinned: Option<bool>,
    pub tts: Option<bool>,
    pub mention_everyone: Option<bool>,
    pub webhook_id: Option<Sf>,
    pub attachments: Option<Vec<IgnoredAny>>,
    pub embeds: Option<Vec<IgnoredAny>>,
}

fn count(v: Option<&Vec<IgnoredAny>>) -> Option<u16> {
    v.map(|v| u16::try_from(v.len()).unwrap_or(u16::MAX))
}

impl WireMessage {
    /// Applies the fields present in this payload over `base`, so partial updates keep the rest.
    #[must_use]
    pub fn merge(&self, base: Option<&models::Message>, keep_content: bool) -> Option<models::Message> {
        let author_id = self.author.as_ref().map(|a| a.id.0).or(base.map(|b| b.author_id))?;
        let content = if keep_content {
            self.content.as_deref().map(Into::into).or_else(|| base.map(|b| b.content.clone())).unwrap_or_default()
        } else {
            Box::default()
        };
        Some(models::Message {
            id: self.id.0,
            channel_id: self.channel_id.0,
            guild_id: self.guild_id.and_then(Sf::id).or(base.and_then(|b| b.guild_id)),
            author_id,
            content,
            edited_at: self.edited_timestamp.or(base.and_then(|b| b.edited_at)),
            kind: self.kind.or(base.map(|b| b.kind)).unwrap_or(0),
            flags: self.flags.or(base.map(|b| b.flags)).unwrap_or(0),
            pinned: self.pinned.or(base.map(|b| b.pinned)).unwrap_or(false),
            tts: self.tts.or(base.map(|b| b.tts)).unwrap_or(false),
            mention_everyone: self.mention_everyone.or(base.map(|b| b.mention_everyone)).unwrap_or(false),
            webhook_id: self.webhook_id.and_then(Sf::id).or(base.and_then(|b| b.webhook_id)),
            attachment_count: count(self.attachments.as_ref()).or(base.map(|b| b.attachment_count)).unwrap_or(0),
            embed_count: count(self.embeds.as_ref()).or(base.map(|b| b.embed_count)).unwrap_or(0),
        })
    }
}

#[derive(Debug, Deserialize)]
pub struct WireVoiceState {
    pub guild_id: Option<Sf>,
    pub channel_id: Option<Sf>,
    pub user_id: Sf,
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
            guild_id: self.guild_id.map_or(guild_id, |g| g.0),
            user_id: self.user_id.0,
            channel_id: self.channel_id.and_then(Sf::id),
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
    pub id: Sf,
    pub name: Option<CompactString>,
    #[serde(default, deserialize_with = "image")]
    pub icon: Option<ImageHash>,
    pub owner_id: Option<Sf>,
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
            name: self.name.clone().or_else(|| base.map(|b| b.name.clone())).unwrap_or_default(),
            icon: self.icon.clone().or_else(|| base.and_then(|b| b.icon.clone())),
            owner_id: self.owner_id.map(|o| o.0).or(base.map(|b| b.owner_id)).unwrap_or(0),
            member_count: self.member_count.or(base.map(|b| b.member_count)).unwrap_or(0),
            premium_tier: self.premium_tier.or(base.map(|b| b.premium_tier)).unwrap_or(0),
            unavailable: self.unavailable.unwrap_or(false),
            large: self.large.or(base.map(|b| b.large)).unwrap_or(false),
            features: self
                .features
                .clone()
                .or_else(|| base.map(|b| b.features.clone()))
                .unwrap_or_default(),
            preferred_locale: self
                .preferred_locale
                .clone()
                .or_else(|| base.map(|b| b.preferred_locale.clone()))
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
    pub id: Sf,
    pub unavailable: Option<bool>,
}

#[derive(Debug, Deserialize)]
pub struct IdOnly {
    pub id: Sf,
}

#[derive(Debug, Deserialize)]
pub struct RoleEvent {
    pub guild_id: Sf,
    pub role: WireRole,
}

#[derive(Debug, Deserialize)]
pub struct RoleDelete {
    pub guild_id: Sf,
    pub role_id: Sf,
}

#[derive(Debug, Deserialize)]
pub struct MemberRemove {
    pub guild_id: Sf,
    pub user: IdOnly,
}

#[derive(Debug, Deserialize)]
pub struct MembersChunk {
    pub guild_id: Sf,
    pub members: Vec<WireMember>,
}

#[derive(Debug, Deserialize)]
pub struct EmojisUpdate {
    pub guild_id: Sf,
    pub emojis: Vec<WireEmoji>,
}

#[derive(Debug, Deserialize)]
pub struct MessageDelete {
    pub id: Sf,
    pub channel_id: Sf,
}

#[derive(Debug, Deserialize)]
pub struct MessageDeleteBulk {
    pub ids: Vec<Sf>,
    pub channel_id: Sf,
}
