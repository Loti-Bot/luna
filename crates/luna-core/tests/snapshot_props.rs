//! Property tests for the snapshot container, which is read back from disk or Redis.

use luna_core::cache::{Cache, CachePolicy};
use luna_core::gateway::SessionState;
use luna_core::snapshot::{DEFAULT_MAX_BYTES, SnapshotData, SnapshotError, SnapshotKey, decode, encode};
use proptest::prelude::*;
use serde_json::value::RawValue;

const HEADER_LEN: usize = 24;

fn session() -> impl Strategy<Value = SessionState> {
    (any::<u32>(), 1u32..64, "[a-f0-9]{0,32}", "wss://[a-z.]{1,20}", any::<u64>()).prop_map(
        |(shard_id, shard_count, session_id, resume_url, sequence)| SessionState {
            shard_id,
            shard_count,
            session_id,
            resume_url,
            sequence,
        },
    )
}

fn data(sessions: Vec<SessionState>, guilds: &[u64]) -> SnapshotData {
    let cache = Cache::new(CachePolicy::default());
    for id in guilds {
        let raw = RawValue::from_string(format!(r#"{{"id":"{id}","name":"g{id}","owner_id":"1"}}"#)).unwrap();
        cache.apply("GUILD_CREATE", &raw);
    }
    SnapshotData::new(1, sessions, cache.dump())
}

/// Wraps `payload` in a well-formed header with a matching CRC, so the bytes reach postcard.
fn container(payload: &[u8], declared: u64) -> Vec<u8> {
    let mut out = b"LUNASNAP".to_vec();
    out.extend_from_slice(&1u16.to_le_bytes());
    out.extend_from_slice(&0u16.to_le_bytes());
    out.extend_from_slice(&declared.to_le_bytes());
    out.extend_from_slice(&crc32fast::hash(payload).to_le_bytes());
    out.extend_from_slice(payload);
    out
}

fn key() -> SnapshotKey {
    SnapshotKey::new(&[3; 32]).unwrap()
}

proptest! {
    #[test]
    fn round_trips(
        sessions in proptest::collection::vec(session(), 0..4),
        guilds in proptest::collection::btree_set(1u64..u64::MAX, 0..8),
        signed in any::<bool>(),
    ) {
        let guilds: Vec<u64> = guilds.into_iter().collect();
        let key = signed.then(key);
        let bytes = encode(&data(sessions.clone(), &guilds), key.as_ref()).unwrap();
        let back = decode(&bytes, DEFAULT_MAX_BYTES, key.as_ref()).unwrap();
        prop_assert_eq!(back.sessions, sessions);
        let mut ids: Vec<u64> = back.cache.guilds.iter().map(|(g, _)| g.id).collect();
        ids.sort_unstable();
        prop_assert_eq!(ids, guilds);
    }

    #[test]
    fn arbitrary_bytes_never_panic(bytes in proptest::collection::vec(any::<u8>(), 0..512), max in any::<u64>()) {
        let _ = decode(&bytes, max, None);
        let _ = decode(&bytes, max, Some(&key()));
    }

    #[test]
    fn arbitrary_payloads_behind_a_valid_header_never_panic(payload in proptest::collection::vec(any::<u8>(), 0..1024)) {
        let bytes = container(&payload, payload.len() as u64);
        if let Ok(data) = decode(&bytes, DEFAULT_MAX_BYTES, None) {
            Cache::new(CachePolicy::default()).restore(data.cache);
        }
    }

    #[test]
    fn truncated_snapshots_are_errors(sessions in proptest::collection::vec(session(), 0..3), cut in any::<prop::sample::Index>(), signed in any::<bool>()) {
        let key = signed.then(key);
        let bytes = encode(&data(sessions, &[1, 2]), key.as_ref()).unwrap();
        let at = cut.index(bytes.len());
        prop_assert!(decode(&bytes[..at], DEFAULT_MAX_BYTES, key.as_ref()).is_err());
    }

    #[test]
    fn declared_length_must_match_the_input(declared in any::<u64>(), max in any::<u64>()) {
        let bytes = container(&[0; 16], declared);
        let result = decode(&bytes, max, None);
        prop_assert!(declared == 16 || result.is_err());
    }
}

#[test]
fn regression_length_near_usize_max_with_unbounded_limit() {
    for declared in [u64::MAX, u64::MAX - 24, u64::MAX - 40, u64::MAX - 56] {
        let mut bytes = container(&[], declared);
        bytes[10..12].copy_from_slice(&1u16.to_le_bytes());
        assert!(matches!(decode(&bytes, u64::MAX, None), Err(SnapshotError::Corrupt)), "declared {declared}");
    }
}

#[test]
fn huge_declared_sequence_lengths_are_rejected_without_allocating_them() {
    // created_unix_ms, shard_count, then a session count of 2^62 as a postcard varint.
    let mut payload = vec![0, 1];
    payload.extend([0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x40]);
    let bytes = container(&payload, payload.len() as u64);
    assert!(matches!(decode(&bytes, DEFAULT_MAX_BYTES, None), Err(SnapshotError::Corrupt)));
    assert!(bytes.len() < HEADER_LEN + 16);
}
