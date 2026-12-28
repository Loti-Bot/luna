//! Compact cached resources. Timestamps are unix milliseconds; embeds, attachments and presences are not stored.

use std::num::NonZeroU64;

pub use compact_str::CompactString;
use serde::{Deserialize, Serialize};

/// Discord never issues id 0, so `Option<Id>` is 8 bytes, not 16.
pub type Id = NonZeroU64;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum ImageHash {
    Packed { bytes: [u8; 16], animated: bool },
    Raw(Box<str>),
}

impl ImageHash {
    #[must_use]
    pub fn parse(hash: &str) -> Self {
        let (animated, hex) = hash.strip_prefix("a_").map_or((false, hash), |hex| (true, hex));
        if hex.len() != 32 || !hex.bytes().all(|digit| digit.is_ascii_digit() || (b'a'..=b'f').contains(&digit)) {
            return Self::Raw(hash.into());
        }

        let mut bytes = [0u8; 16];
        for (byte, digits) in bytes.iter_mut().zip(hex.as_bytes().chunks(2)) {
            *byte = (nibble(digits[0]) << 4) | nibble(digits[1]);
        }

        Self::Packed { bytes, animated }
    }

    #[must_use]
    pub fn to_hash_string(&self) -> String {
        use std::fmt::Write as _;

        let (bytes, animated) = match self {
            Self::Raw(hash) => return hash.to_string(),
            Self::Packed { bytes, animated } => (bytes, *animated),
        };

        let mut hash = String::with_capacity(34);
        if animated {
            hash.push_str("a_");
        }
        for byte in bytes {
            let _ = write!(hash, "{byte:02x}");
        }

        hash
    }

    #[must_use]
    pub fn animated(&self) -> bool {
        match self {
            Self::Packed { animated, .. } => *animated,
            Self::Raw(hash) => hash.starts_with("a_"),
        }
    }
}

fn nibble(digit: u8) -> u8 {
    if digit.is_ascii_digit() { digit - b'0' } else { digit - b'a' + 10 }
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
pub fn parse_timestamp(text: &str) -> Option<i64> {
    let bytes = text.as_bytes();
    if bytes.len() < 19
        || bytes[4] != b'-'
        || bytes[7] != b'-'
        || !matches!(bytes[10], b'T' | b' ')
        || bytes[13] != b':'
        || bytes[16] != b':'
    {
        return None;
    }

    let number = |range: std::ops::Range<usize>| -> Option<i64> { text.get(range)?.parse().ok() };
    let (year, month, day) = (number(0..4)?, number(5..7)?, number(8..10)?);
    let (hour, minute, second) = (number(11..13)?, number(14..16)?, number(17..19)?);
    if !(1..=12).contains(&month) || !(1..=31).contains(&day) || hour > 23 || minute > 59 || second > 60 {
        return None;
    }

    let mut rest = &text[19..];
    let mut millis = 0;
    if let Some(fraction) = rest.strip_prefix('.') {
        let digit_count = fraction.bytes().take_while(u8::is_ascii_digit).count();
        let padded: String = fraction[..digit_count].chars().chain("000".chars()).take(3).collect();
        millis = padded.parse().ok()?;
        rest = &fraction[digit_count..];
    }

    let offset_minutes = parse_offset_minutes(rest)?;
    let days = days_from_civil(year, month, day);
    Some((((days * 24 + hour) * 60 + minute - offset_minutes) * 60 + second) * 1000 + millis)
}

fn parse_offset_minutes(offset: &str) -> Option<i64> {
    if matches!(offset, "" | "Z" | "z") {
        return Some(0);
    }
    if offset.len() != 6 || !offset.starts_with(['+', '-']) || offset.as_bytes()[3] != b':' {
        return None;
    }

    let sign = if offset.starts_with('-') { -1 } else { 1 };
    let hours: i64 = offset[1..3].parse().ok()?;
    let minutes: i64 = offset[4..6].parse().ok()?;
    Some(sign * (hours * 60 + minutes))
}

/// Howard Hinnant's algorithm: days since 1970-01-01 for a proleptic Gregorian date.
fn days_from_civil(year: i64, month: i64, day: i64) -> i64 {
    // Years start in March so the leap day comes last.
    let year = if month <= 2 { year - 1 } else { year };
    let month_from_march = (month + 9) % 12;

    let era = year.div_euclid(400);
    let year_of_era = year - era * 400;
    let day_of_year = (153 * month_from_march + 2) / 5 + day - 1;
    let day_of_era = year_of_era * 365 + year_of_era / 4 - year_of_era / 100 + day_of_year;

    era * 146_097 + day_of_era - 719_468
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn image_hash_round_trip() {
        let hash = "a_1269e74af4df7417b13759eae50c83dc";
        let parsed = ImageHash::parse(hash);
        assert!(matches!(parsed, ImageHash::Packed { animated: true, .. }));
        assert_eq!(parsed.to_hash_string(), hash);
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
