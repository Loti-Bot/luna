//! Cache and session snapshots that survive restarts.
//!
//! Layout: `LUNASNAP` magic, `u16` format version, `u16` flags, `u64` payload length,
//! `u32` CRC-32 of the payload, the postcard-encoded [`SnapshotData`], and, when the `SIGNED`
//! flag is set, an HMAC-SHA256 tag over everything before it.
//!
//! Decoding never executes code and is bounded by `max_bytes`, but the CRC only detects
//! corruption. Without a [`SnapshotKey`], anyone who can write the snapshot file or Redis key
//! chooses what the cache starts with. With one, unsigned and tampered snapshots are rejected
//! before their payload is parsed.

use std::io::{Read, Write};
use std::path::{Path, PathBuf};
use std::time::{SystemTime, UNIX_EPOCH};

use hmac::{Hmac, KeyInit, Mac};
use serde::{Deserialize, Serialize};
use sha2::Sha256;

use crate::cache::CacheDump;
use crate::gateway::SessionState;

const MAGIC: &[u8; 8] = b"LUNASNAP";
const VERSION: u16 = 1;
const HEADER_LEN: usize = 8 + 2 + 2 + 8 + 4;
const FLAG_SIGNED: u16 = 1;
const TAG_LEN: usize = 32;
const MIN_KEY_LEN: usize = 32;

/// Secret used to sign snapshots. Every process that reads a snapshot needs the same key.
#[derive(Clone)]
pub struct SnapshotKey(Box<[u8]>);

impl SnapshotKey {
    pub fn new(key: &[u8]) -> Result<Self, SnapshotError> {
        if key.len() < MIN_KEY_LEN {
            return Err(SnapshotError::WeakKey(MIN_KEY_LEN));
        }
        Ok(Self(key.into()))
    }

    fn mac(&self) -> Hmac<Sha256> {
        <Hmac<Sha256> as KeyInit>::new_from_slice(&self.0).expect("HMAC accepts keys of any length")
    }
}

impl std::fmt::Debug for SnapshotKey {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("SnapshotKey(<redacted>)")
    }
}
pub const DEFAULT_MAX_BYTES: u64 = 4 * 1024 * 1024 * 1024;

#[derive(Debug, Default, Serialize, Deserialize)]
pub struct SnapshotData {
    pub created_unix_ms: i64,
    pub shard_count: u32,
    pub sessions: Vec<SessionState>,
    pub cache: CacheDump,
}

impl SnapshotData {
    #[must_use]
    pub fn new(shard_count: u32, sessions: Vec<SessionState>, cache: CacheDump) -> Self {
        let created_unix_ms = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_or(0, |d| i64::try_from(d.as_millis()).unwrap_or(i64::MAX));
        Self { created_unix_ms, shard_count, sessions, cache }
    }

    #[must_use]
    pub fn age_ms(&self) -> i64 {
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_or(0, |d| i64::try_from(d.as_millis()).unwrap_or(i64::MAX));
        now.saturating_sub(self.created_unix_ms)
    }
}

#[derive(Debug, thiserror::Error)]
pub enum SnapshotError {
    #[error("snapshot io: {0}")]
    Io(#[from] std::io::Error),
    #[error("not a Luna snapshot")]
    BadMagic,
    #[error("snapshot format version {0} is not supported (expected {VERSION})")]
    Version(u16),
    #[error("snapshot is {0} bytes, over the {1} byte limit")]
    TooLarge(u64, u64),
    #[error("snapshot is truncated or corrupt")]
    Corrupt,
    #[error("snapshot encoding failed: {0}")]
    Encode(String),
    #[error("snapshot is not signed, but a snapshot key is configured")]
    Unsigned,
    #[error("snapshot signature does not match: it was changed or signed with another key")]
    BadSignature,
    #[error("snapshot key must be at least {0} bytes")]
    WeakKey(usize),
}

pub fn encode(data: &SnapshotData, key: Option<&SnapshotKey>) -> Result<Vec<u8>, SnapshotError> {
    let payload = postcard::to_stdvec(data).map_err(|e| SnapshotError::Encode(e.to_string()))?;
    let flags = if key.is_some() { FLAG_SIGNED } else { 0 };
    let mut out = Vec::with_capacity(HEADER_LEN + payload.len() + TAG_LEN);
    out.extend_from_slice(MAGIC);
    out.extend_from_slice(&VERSION.to_le_bytes());
    out.extend_from_slice(&flags.to_le_bytes());
    out.extend_from_slice(&(payload.len() as u64).to_le_bytes());
    out.extend_from_slice(&crc32fast::hash(&payload).to_le_bytes());
    out.extend_from_slice(&payload);
    if let Some(key) = key {
        let mut mac = key.mac();
        mac.update(&out);
        out.extend_from_slice(&mac.finalize().into_bytes());
    }
    Ok(out)
}

/// With `key`, only snapshots signed with that key are accepted. Without one, signed and
/// unsigned snapshots are both read and the signature is not checked.
pub fn decode(bytes: &[u8], max_bytes: u64, key: Option<&SnapshotKey>) -> Result<SnapshotData, SnapshotError> {
    if bytes.len() as u64 > max_bytes {
        return Err(SnapshotError::TooLarge(bytes.len() as u64, max_bytes));
    }
    let header = bytes.get(..HEADER_LEN).ok_or(SnapshotError::Corrupt)?;
    let Header { len, signed } = check_header(header, max_bytes)?;
    let body_end = usize::try_from(len).ok().and_then(|l| l.checked_add(HEADER_LEN)).ok_or(SnapshotError::Corrupt)?;
    // `len` is only bounded by `max_bytes`, which callers may set to `u64::MAX`.
    if Some(bytes.len()) != body_end.checked_add(if signed { TAG_LEN } else { 0 }) {
        return Err(SnapshotError::Corrupt);
    }
    if let Some(key) = key {
        if !signed {
            return Err(SnapshotError::Unsigned);
        }
        let mut mac = key.mac();
        mac.update(&bytes[..body_end]);
        mac.verify_slice(&bytes[body_end..]).map_err(|_| SnapshotError::BadSignature)?;
    }
    let payload = &bytes[HEADER_LEN..body_end];
    let crc = u32::from_le_bytes(header[20..24].try_into().map_err(|_| SnapshotError::Corrupt)?);
    if crc32fast::hash(payload) != crc {
        return Err(SnapshotError::Corrupt);
    }
    postcard::from_bytes(payload).map_err(|_| SnapshotError::Corrupt)
}

struct Header {
    len: u64,
    signed: bool,
}

fn check_header(header: &[u8], max_bytes: u64) -> Result<Header, SnapshotError> {
    if &header[..8] != MAGIC {
        return Err(SnapshotError::BadMagic);
    }
    let version = u16::from_le_bytes([header[8], header[9]]);
    if version != VERSION {
        return Err(SnapshotError::Version(version));
    }
    let flags = u16::from_le_bytes([header[10], header[11]]);
    if flags & !FLAG_SIGNED != 0 {
        return Err(SnapshotError::Corrupt);
    }
    let len = u64::from_le_bytes(header[12..20].try_into().map_err(|_| SnapshotError::Corrupt)?);
    if len > max_bytes {
        return Err(SnapshotError::TooLarge(len, max_bytes));
    }
    Ok(Header { len, signed: flags & FLAG_SIGNED != 0 })
}

/// Writes atomically: a temporary file in the same directory is synced, then renamed.
pub fn save(path: &Path, data: &SnapshotData, key: Option<&SnapshotKey>) -> Result<u64, SnapshotError> {
    let bytes = encode(data, key)?;
    let tmp = tmp_path(path);
    let result = (|| {
        let mut opts = std::fs::OpenOptions::new();
        opts.write(true).create_new(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            opts.mode(0o600);
        }
        let mut f = opts.open(&tmp)?;
        f.write_all(&bytes)?;
        f.sync_all()?;
        drop(f);
        std::fs::rename(&tmp, path)
    })();
    if result.is_err() {
        let _ = std::fs::remove_file(&tmp);
    }
    result?;
    Ok(bytes.len() as u64)
}

pub fn load(path: &Path, max_bytes: u64, key: Option<&SnapshotKey>) -> Result<SnapshotData, SnapshotError> {
    let mut f = std::fs::File::open(path)?;
    let size = f.metadata()?.len();
    if size > max_bytes {
        return Err(SnapshotError::TooLarge(size, max_bytes));
    }
    let mut header = [0u8; HEADER_LEN];
    f.read_exact(&mut header).map_err(|_| SnapshotError::Corrupt)?;
    let Header { len, signed } = check_header(&header, max_bytes)?;
    let tag = if signed { TAG_LEN as u64 } else { 0 };
    if Some(size) != (HEADER_LEN as u64).checked_add(len).and_then(|n| n.checked_add(tag)) {
        return Err(SnapshotError::Corrupt);
    }
    let mut bytes = Vec::with_capacity(usize::try_from(size).map_err(|_| SnapshotError::TooLarge(size, max_bytes))?);
    bytes.extend_from_slice(&header);
    f.read_to_end(&mut bytes)?;
    decode(&bytes, max_bytes, key)
}

fn tmp_path(path: &Path) -> PathBuf {
    let mut name = path.file_name().map(std::ffi::OsStr::to_os_string).unwrap_or_default();
    name.push(format!(".tmp-{}-{}", std::process::id(), rand::random::<u32>()));
    path.with_file_name(name)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cache::{Cache, CachePolicy};
    use serde_json::value::RawValue;

    fn sample() -> SnapshotData {
        let cache = Cache::new(CachePolicy::default());
        let g = RawValue::from_string(r#"{"id":"1","name":"g","owner_id":"2"}"#.into()).unwrap();
        cache.apply("GUILD_CREATE", &g);
        let session = SessionState {
            shard_id: 0,
            shard_count: 1,
            session_id: "s".into(),
            resume_url: "wss://x".into(),
            sequence: 42,
        };
        SnapshotData::new(1, vec![session], cache.dump())
    }

    #[test]
    fn round_trip_through_file() {
        let dir = std::env::temp_dir().join(format!("luna-snap-{}", rand::random::<u64>()));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("cache.snap");
        save(&path, &sample(), None).unwrap();
        save(&path, &sample(), None).unwrap();
        let loaded = load(&path, DEFAULT_MAX_BYTES, None).unwrap();
        assert_eq!(loaded.sessions[0].sequence, 42);
        assert_eq!(loaded.cache.guilds.len(), 1);
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn rejects_corruption_and_limits() {
        let mut bytes = encode(&sample(), None).unwrap();
        assert!(decode(&bytes, 10, None).is_err());
        let last = bytes.len() - 1;
        bytes[last] ^= 0xff;
        assert!(matches!(decode(&bytes, DEFAULT_MAX_BYTES, None), Err(SnapshotError::Corrupt)));
        bytes[0] = b'X';
        assert!(matches!(decode(&bytes, DEFAULT_MAX_BYTES, None), Err(SnapshotError::BadMagic)));
        assert!(matches!(decode(&bytes[..5], DEFAULT_MAX_BYTES, None), Err(SnapshotError::Corrupt)));
    }

    #[test]
    fn rejects_lying_length_field() {
        let mut bytes = encode(&sample(), None).unwrap();
        bytes[12..20].copy_from_slice(&u64::MAX.to_le_bytes());
        assert!(matches!(decode(&bytes, DEFAULT_MAX_BYTES, None), Err(SnapshotError::TooLarge(..))));
    }

    #[test]
    fn signed_snapshots_reject_tampering_other_keys_and_downgrades() {
        let key = SnapshotKey::new(&[7; 32]).unwrap();
        let other = SnapshotKey::new(&[8; 32]).unwrap();
        let signed = encode(&sample(), Some(&key)).unwrap();
        assert_eq!(decode(&signed, DEFAULT_MAX_BYTES, Some(&key)).unwrap().sessions[0].sequence, 42);
        assert!(decode(&signed, DEFAULT_MAX_BYTES, None).is_ok());
        assert!(matches!(decode(&signed, DEFAULT_MAX_BYTES, Some(&other)), Err(SnapshotError::BadSignature)));

        let mut tampered = signed.clone();
        tampered[HEADER_LEN] ^= 1;
        assert!(matches!(decode(&tampered, DEFAULT_MAX_BYTES, Some(&key)), Err(SnapshotError::BadSignature)));

        let unsigned = encode(&sample(), None).unwrap();
        assert!(matches!(decode(&unsigned, DEFAULT_MAX_BYTES, Some(&key)), Err(SnapshotError::Unsigned)));
        assert!(SnapshotKey::new(b"short").is_err());
        assert_eq!(format!("{key:?}"), "SnapshotKey(<redacted>)");
    }

    #[test]
    fn signed_file_round_trip() {
        let key = SnapshotKey::new(&[1; 48]).unwrap();
        let dir = std::env::temp_dir().join(format!("luna-snap-{}", rand::random::<u64>()));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("cache.snap");
        save(&path, &sample(), Some(&key)).unwrap();
        assert_eq!(load(&path, DEFAULT_MAX_BYTES, Some(&key)).unwrap().cache.guilds.len(), 1);
        std::fs::remove_dir_all(dir).unwrap();
    }
}
