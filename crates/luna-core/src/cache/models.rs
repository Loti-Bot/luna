//! Compact cached representations of Discord resources.
//!
//! Snowflakes are `u64` (optional ones are [`Id`], so `None` costs no extra space), timestamps
//! are unix milliseconds, image hashes are packed into 16 bytes, and short strings such as names
//! are stored inline up to 24 bytes instead of in a separate allocation. Fields a bot rarely
//! reads from cache (embeds, attachments, presences) are not stored at all.

use std::num::NonZeroU64;

pub use compact_str::CompactString;
use serde::{Deserialize, Serialize};

/// An optional snowflake. Discord never issues id 0, so `Option<Id>` is 8 bytes, not 16.
pub type Id = NonZeroU64;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum ImageHash {
    Packed { bytes: [u8; 16], animated: bool },
    Raw(Box<str>),
}

impl ImageHash {
    #[must_use]
    pub fn parse(s: &str) -> Self {
        let (animated, hex) = s.strip_prefix("a_").map_or((false, s), |h| (true, h));
        let mut bytes = [0u8; 16];
        if hex.len() == 32 && hex.bytes().all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b)) {
            for (i, chunk) in hex.as_bytes().chunks(2).enumerate() {
                bytes[i] = (nibble(chunk[0]) << 4) | nibble(chunk[1]);
            }
            Self::Packed { bytes, animated }
        } else {
            Self::Raw(s.into())
        }
    }

    #[must_use]
    pub fn to_hash_string(&self) -> String {
        match self {
            Self::Raw(s) => s.to_string(),
            Self::Packed { bytes, animated } => {
                use std::fmt::Write as _;
                let mut out = String::with_capacity(34);
                if *animated {
                    out.push_str("a_");
                }
                for b in bytes {
                    let _ = write!(out, "{b:02x}");
                }
                out
            }
        }
    }

    #[must_use]
    pub fn animated(&self) -> bool {
        match self {
            Self::Packed { animated, .. } => *animated,
            Self::Raw(s) => s.starts_with("a_"),
        }
    }
}

fn nibble(b: u8) -> u8 {
    if b.is_ascii_digit() { b - b'0' } else { b - b'a' + 10 }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct User {
    pub id: u64,
    pub username: CompactString,
    pub global_name: Option<CompactString>,
    pub discriminator: u16,
    pub avatar: Option<ImageHash>,
    pub bot: bool,
    pub system: bool,
    pub public_flags: u32,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Guild {
    pub id: u64,
    pub name: CompactString,
    pub icon: Option<ImageHash>,
    pub owner_id: u64,
    pub member_count: u32,
    pub premium_tier: u8,
    pub unavailable: bool,
    pub large: bool,
    pub features: Box<[CompactString]>,
    pub preferred_locale: CompactString,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct Overwrite {
    pub id: u64,
    /// 0 for a role, 1 for a member.
    pub kind: u8,
    pub allow: u64,
    pub deny: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Channel {
    pub id: u64,
    pub guild_id: Option<Id>,
    pub kind: u8,
    pub name: Option<CompactString>,
    pub position: i32,
    pub parent_id: Option<Id>,
    pub topic: Option<Box<str>>,
    pub nsfw: bool,
    pub rate_limit_per_user: u32,
    pub owner_id: Option<Id>,
    pub overwrites: Box<[Overwrite]>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Role {
    pub id: u64,
    pub guild_id: u64,
    pub name: CompactString,
    pub color: u32,
    pub position: i32,
    pub permissions: u64,
    pub hoist: bool,
    pub managed: bool,
    pub mentionable: bool,
    pub icon: Option<ImageHash>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Emoji {
    pub id: u64,
    pub guild_id: u64,
    pub name: CompactString,
    pub animated: bool,
    pub available: bool,
    pub managed: bool,
    pub roles: Box<[u64]>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Member {
    pub guild_id: u64,
    pub user_id: u64,
    pub nick: Option<CompactString>,
    pub avatar: Option<ImageHash>,
    pub roles: Box<[u64]>,
    pub joined_at: Option<i64>,
    pub premium_since: Option<i64>,
    pub communication_disabled_until: Option<i64>,
    pub flags: u32,
    pub pending: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Message {
    pub id: u64,
    pub channel_id: u64,
    pub guild_id: Option<Id>,
    pub author_id: u64,
    pub content: Box<str>,
    pub edited_at: Option<i64>,
    pub kind: u8,
    pub flags: u32,
    pub pinned: bool,
    pub tts: bool,
    pub mention_everyone: bool,
    pub webhook_id: Option<Id>,
    pub attachment_count: u16,
    pub embed_count: u16,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct VoiceState {
    pub guild_id: u64,
    pub user_id: u64,
    pub channel_id: Option<Id>,
    pub session_id: Box<str>,
    pub self_mute: bool,
    pub self_deaf: bool,
    pub mute: bool,
    pub deaf: bool,
    pub self_stream: bool,
    pub self_video: bool,
    pub suppress: bool,
}

/// Milliseconds since the unix epoch encoded in a snowflake.
#[must_use]
pub fn snowflake_timestamp(id: u64) -> i64 {
    i64::try_from((id >> 22) + 1_420_070_400_000).unwrap_or(i64::MAX)
}

/// Parses Discord's ISO 8601 timestamps (`2021-01-01T00:00:00.000000+00:00`) to unix ms.
#[must_use]
pub fn parse_timestamp(s: &str) -> Option<i64> {
    let b = s.as_bytes();
    if b.len() < 19 || b[4] != b'-' || b[7] != b'-' || !matches!(b[10], b'T' | b' ') || b[13] != b':' || b[16] != b':' {
        return None;
    }
    let num = |r: std::ops::Range<usize>| -> Option<i64> { s.get(r)?.parse().ok() };
    let (year, month, day) = (num(0..4)?, num(5..7)?, num(8..10)?);
    let (hour, minute, second) = (num(11..13)?, num(14..16)?, num(17..19)?);
    if !(1..=12).contains(&month) || !(1..=31).contains(&day) || hour > 23 || minute > 59 || second > 60 {
        return None;
    }
    let mut rest = &s[19..];
    let mut millis = 0;
    if let Some(frac) = rest.strip_prefix('.') {
        let digits = frac.bytes().take_while(u8::is_ascii_digit).count();
        let ms: String = frac[..digits].chars().chain("000".chars()).take(3).collect();
        millis = ms.parse().ok()?;
        rest = &frac[digits..];
    }
    let offset_minutes = match rest {
        "" | "Z" | "z" => 0,
        tz if tz.len() == 6 && (tz.starts_with('+') || tz.starts_with('-')) && tz.as_bytes()[3] == b':' => {
            let sign = if tz.starts_with('-') { -1 } else { 1 };
            sign * (tz[1..3].parse::<i64>().ok()? * 60 + tz[4..6].parse::<i64>().ok()?)
        }
        _ => return None,
    };
    let days = days_from_civil(year, month, day);
    Some((((days * 24 + hour) * 60 + minute - offset_minutes) * 60 + second) * 1000 + millis)
}

/// Howard Hinnant's algorithm: days since 1970-01-01 for a proleptic Gregorian date.
fn days_from_civil(y: i64, m: i64, d: i64) -> i64 {
    let y = if m <= 2 { y - 1 } else { y };
    let era = y.div_euclid(400);
    let yoe = y - era * 400;
    let mp = (m + 9) % 12;
    let doy = (153 * mp + 2) / 5 + d - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    era * 146_097 + doe - 719_468
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn image_hash_round_trip() {
        let h = "a_1269e74af4df7417b13759eae50c83dc";
        let parsed = ImageHash::parse(h);
        assert!(matches!(parsed, ImageHash::Packed { animated: true, .. }));
        assert_eq!(parsed.to_hash_string(), h);
        assert_eq!(ImageHash::parse("weird").to_hash_string(), "weird");
    }

    #[test]
    fn parses_timestamps() {
        assert_eq!(parse_timestamp("1970-01-01T00:00:00+00:00"), Some(0));
        assert_eq!(parse_timestamp("2021-01-01T00:00:00.123456+00:00"), Some(1_609_459_200_123));
        assert_eq!(parse_timestamp("2021-01-01T01:00:00+01:00"), Some(1_609_459_200_000));
        assert_eq!(parse_timestamp("2021-01-01T00:00:00Z"), Some(1_609_459_200_000));
        assert_eq!(parse_timestamp("garbage"), None);
    }

    #[test]
    fn snowflake_time() {
        assert_eq!(snowflake_timestamp(175_928_847_299_117_063), 1_462_015_105_796);
    }
}
