//! Gateway payload shapes, parsed only far enough to fill the cache.

use std::fmt;

use serde::de::{self, Deserializer, IgnoredAny, Visitor};
use serde::Deserialize;

use super::models::{self, ImageHash, parse_timestamp};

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

fn boxed(s: Option<String>) -> Option<Box<str>> {
    s.map(String::into_boxed_str)
}

fn image(s: Option<&String>) -> Option<ImageHash> {
    s.map(|h| ImageHash::parse(h))
}

fn ts(s: Option<&String>) -> Option<i64> {
    s.and_then(|v| parse_timestamp(v))
}

#[derive(Debug, Deserialize)]
pub struct WireUser {
    pub id: Sf,
    #[serde(default)]
    pub username: String,
    pub global_name: Option<String>,
    pub discriminator: Option<String>,
    pub avatar: Option<String>,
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
            avatar: image(self.avatar.as_ref()),
            username: self.username.into_boxed_str(),
            global_name: boxed(self.global_name),
            discriminator: self.discriminator.and_then(|d| d.parse().ok()).unwrap_or(0),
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
    pub name: Option<String>,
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
            guild_id: self.guild_id.map(|g| g.0).or(guild_id),
            kind: self.kind,
            name: boxed(self.name),
            position: self.position.unwrap_or(0),
            parent_id: self.parent_id.map(|p| p.0),
            topic: boxed(self.topic),
            nsfw: self.nsfw,
            rate_limit_per_user: self.rate_limit_per_user.unwrap_or(0),
            owner_id: self.owner_id.map(|o| o.0),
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
    pub name: String,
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
    pub icon: Option<String>,
}

impl WireRole {
    #[must_use]
    pub fn into_model(self, guild_id: u64) -> models::Role {
        models::Role {
            id: self.id.0,
            guild_id,
            icon: image(self.icon.as_ref()),
            name: self.name.into_boxed_str(),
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
    pub name: Option<String>,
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
            name: self.name.unwrap_or_default().into_boxed_str(),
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
    pub nick: Option<String>,
    pub avatar: Option<String>,
    pub roles: Option<Vec<Sf>>,
    pub joined_at: Option<String>,
    pub premium_since: Option<String>,
    pub communication_disabled_until: Option<String>,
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
            avatar: image(self.avatar.as_ref()),
            joined_at: ts(self.joined_at.as_ref()),
            premium_since: ts(self.premium_since.as_ref()),
            communication_disabled_until: ts(self.communication_disabled_until.as_ref()),
            nick: boxed(self.nick),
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
    pub edited_timestamp: Option<String>,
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
            guild_id: self.guild_id.map(|g| g.0).or(base.and_then(|b| b.guild_id)),
            author_id,
            content,
            edited_at: ts(self.edited_timestamp.as_ref()).or(base.and_then(|b| b.edited_at)),
            kind: self.kind.or(base.map(|b| b.kind)).unwrap_or(0),
            flags: self.flags.or(base.map(|b| b.flags)).unwrap_or(0),
            pinned: self.pinned.or(base.map(|b| b.pinned)).unwrap_or(false),
            tts: self.tts.or(base.map(|b| b.tts)).unwrap_or(false),
            mention_everyone: self.mention_everyone.or(base.map(|b| b.mention_everyone)).unwrap_or(false),
            webhook_id: self.webhook_id.map(|w| w.0).or(base.and_then(|b| b.webhook_id)),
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
            channel_id: self.channel_id.map(|c| c.0),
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
    pub name: Option<String>,
    pub icon: Option<String>,
    pub owner_id: Option<Sf>,
    pub member_count: Option<u32>,
    pub premium_tier: Option<u8>,
    pub unavailable: Option<bool>,
    pub large: Option<bool>,
    pub features: Option<Vec<String>>,
    pub preferred_locale: Option<String>,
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
            name: self.name.as_deref().map(Into::into).or_else(|| base.map(|b| b.name.clone())).unwrap_or_default(),
            icon: self.icon.as_ref().map(|h| ImageHash::parse(h)).or_else(|| base.and_then(|b| b.icon.clone())),
            owner_id: self.owner_id.map(|o| o.0).or(base.map(|b| b.owner_id)).unwrap_or(0),
            member_count: self.member_count.or(base.map(|b| b.member_count)).unwrap_or(0),
            premium_tier: self.premium_tier.or(base.map(|b| b.premium_tier)).unwrap_or(0),
            unavailable: self.unavailable.unwrap_or(false),
            large: self.large.or(base.map(|b| b.large)).unwrap_or(false),
            features: self
                .features
                .as_ref()
                .map(|f| f.iter().map(|s| s.as_str().into()).collect())
                .or_else(|| base.map(|b| b.features.clone()))
                .unwrap_or_default(),
            preferred_locale: self
                .preferred_locale
                .as_deref()
                .map(Into::into)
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
