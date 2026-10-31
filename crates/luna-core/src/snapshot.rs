//! Cache and session snapshots that survive restarts.
//!
//! Layout: `LUNASNAP` magic, `u16` format version, `u16` reserved, `u64` payload length,
//! `u32` CRC-32 of the payload, then the postcard-encoded [`SnapshotData`]. Decoding never
//! executes code and is bounded by `max_bytes`, but the CRC only detects corruption. Anyone
//! who can write the snapshot file can choose what the bot's cache contains, so keep it in a
//! directory only the bot's user can write.

use std::io::{Read, Write};
use std::path::{Path, PathBuf};
use std::time::{SystemTime, UNIX_EPOCH};

use serde::{Deserialize, Serialize};

use crate::cache::CacheDump;
use crate::gateway::SessionState;

const MAGIC: &[u8; 8] = b"LUNASNAP";
const VERSION: u16 = 1;
const HEADER_LEN: usize = 8 + 2 + 2 + 8 + 4;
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
        let created_unix_ms =
            SystemTime::now().duration_since(UNIX_EPOCH).map_or(0, |d| i64::try_from(d.as_millis()).unwrap_or(i64::MAX));
        Self { created_unix_ms, shard_count, sessions, cache }
    }

    #[must_use]
    pub fn age_ms(&self) -> i64 {
        let now = SystemTime::now().duration_since(UNIX_EPOCH).map_or(0, |d| i64::try_from(d.as_millis()).unwrap_or(i64::MAX));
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
}

pub fn encode(data: &SnapshotData) -> Result<Vec<u8>, SnapshotError> {
    let payload = postcard::to_stdvec(data).map_err(|e| SnapshotError::Encode(e.to_string()))?;
    let mut out = Vec::with_capacity(HEADER_LEN + payload.len());
    out.extend_from_slice(MAGIC);
    out.extend_from_slice(&VERSION.to_le_bytes());
    out.extend_from_slice(&0u16.to_le_bytes());
    out.extend_from_slice(&(payload.len() as u64).to_le_bytes());
    out.extend_from_slice(&crc32fast::hash(&payload).to_le_bytes());
    out.extend_from_slice(&payload);
    Ok(out)
}

pub fn decode(bytes: &[u8], max_bytes: u64) -> Result<SnapshotData, SnapshotError> {
    if bytes.len() as u64 > max_bytes {
        return Err(SnapshotError::TooLarge(bytes.len() as u64, max_bytes));
    }
    let (header, payload) = bytes.split_at_checked(HEADER_LEN).ok_or(SnapshotError::Corrupt)?;
    let len = check_header(header, max_bytes)?;
    if payload.len() as u64 != len {
        return Err(SnapshotError::Corrupt);
    }
    let crc = u32::from_le_bytes(header[20..24].try_into().map_err(|_| SnapshotError::Corrupt)?);
    if crc32fast::hash(payload) != crc {
        return Err(SnapshotError::Corrupt);
    }
    postcard::from_bytes(payload).map_err(|_| SnapshotError::Corrupt)
}

fn check_header(header: &[u8], max_bytes: u64) -> Result<u64, SnapshotError> {
    if &header[..8] != MAGIC {
        return Err(SnapshotError::BadMagic);
    }
    let version = u16::from_le_bytes([header[8], header[9]]);
    if version != VERSION {
        return Err(SnapshotError::Version(version));
    }
    let len = u64::from_le_bytes(header[12..20].try_into().map_err(|_| SnapshotError::Corrupt)?);
    if len > max_bytes {
        return Err(SnapshotError::TooLarge(len, max_bytes));
    }
    Ok(len)
}

/// Writes atomically: a temporary file in the same directory is synced, then renamed.
pub fn save(path: &Path, data: &SnapshotData) -> Result<u64, SnapshotError> {
    let bytes = encode(data)?;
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

pub fn load(path: &Path, max_bytes: u64) -> Result<SnapshotData, SnapshotError> {
    let mut f = std::fs::File::open(path)?;
    let size = f.metadata()?.len();
    if size > max_bytes {
        return Err(SnapshotError::TooLarge(size, max_bytes));
    }
    let mut header = [0u8; HEADER_LEN];
    f.read_exact(&mut header).map_err(|_| SnapshotError::Corrupt)?;
    let len = check_header(&header, max_bytes)?;
    if size != HEADER_LEN as u64 + len {
        return Err(SnapshotError::Corrupt);
    }
    let mut bytes = Vec::with_capacity(usize::try_from(size).map_err(|_| SnapshotError::TooLarge(size, max_bytes))?);
    bytes.extend_from_slice(&header);
    f.read_to_end(&mut bytes)?;
    decode(&bytes, max_bytes)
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
        let session = SessionState { shard_id: 0, shard_count: 1, session_id: "s".into(), resume_url: "wss://x".into(), sequence: 42 };
        SnapshotData::new(1, vec![session], cache.dump())
    }

    #[test]
    fn round_trip_through_file() {
        let dir = std::env::temp_dir().join(format!("luna-snap-{}", rand::random::<u64>()));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("cache.snap");
        save(&path, &sample()).unwrap();
        save(&path, &sample()).unwrap();
        let loaded = load(&path, DEFAULT_MAX_BYTES).unwrap();
        assert_eq!(loaded.sessions[0].sequence, 42);
        assert_eq!(loaded.cache.guilds.len(), 1);
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn rejects_corruption_and_limits() {
        let mut bytes = encode(&sample()).unwrap();
        assert!(decode(&bytes, 10).is_err());
        let last = bytes.len() - 1;
        bytes[last] ^= 0xff;
        assert!(matches!(decode(&bytes, DEFAULT_MAX_BYTES), Err(SnapshotError::Corrupt)));
        bytes[0] = b'X';
        assert!(matches!(decode(&bytes, DEFAULT_MAX_BYTES), Err(SnapshotError::BadMagic)));
        assert!(matches!(decode(&bytes[..5], DEFAULT_MAX_BYTES), Err(SnapshotError::Corrupt)));
    }

    #[test]
    fn rejects_lying_length_field() {
        let mut bytes = encode(&sample()).unwrap();
        bytes[12..20].copy_from_slice(&u64::MAX.to_le_bytes());
        assert!(matches!(decode(&bytes, DEFAULT_MAX_BYTES), Err(SnapshotError::TooLarge(..))));
    }
}
