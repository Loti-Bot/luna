//! Snapshot files and Redis values. Input: `[mode, bytes...]`. Odd modes wrap the bytes in a
//! valid header and CRC so they reach the postcard decoder instead of stopping at the checksum.
#![no_main]

use libfuzzer_sys::fuzz_target;
use luna_core::cache::{Cache, CachePolicy};
use luna_core::snapshot::{SnapshotKey, decode};

fuzz_target!(|data: &[u8]| {
    let [mode, rest @ ..] = data else { return };
    let max = if mode & 2 == 0 { u64::MAX } else { 1 << 20 };
    let key = SnapshotKey::new(&[7; 32]).unwrap();

    if mode & 1 == 0 {
        let _ = decode(rest, max, Some(&key));
        if let Ok(snapshot) = decode(rest, max, None) {
            Cache::new(CachePolicy::default()).restore(snapshot.cache);
        }
        return;
    }

    let mut bytes = b"LUNASNAP".to_vec();
    bytes.extend_from_slice(&1u16.to_le_bytes());
    bytes.extend_from_slice(&0u16.to_le_bytes());
    bytes.extend_from_slice(&(rest.len() as u64).to_le_bytes());
    bytes.extend_from_slice(&crc32fast::hash(rest).to_le_bytes());
    bytes.extend_from_slice(rest);

    if let Ok(snapshot) = decode(&bytes, max, None) {
        Cache::new(CachePolicy::default()).restore(snapshot.cache);
    }
});
