//! Any dispatch body must either fill the cache or be ignored, never panic.

use luna_core::cache::{Cache, CachePolicy};
use proptest::prelude::*;
use serde_json::value::RawValue;
use serde_json::{Map, Value, json};

const EVENTS: [&str; 22] = [
    "READY",
    "USER_UPDATE",
    "GUILD_CREATE",
    "GUILD_UPDATE",
    "GUILD_DELETE",
    "CHANNEL_CREATE",
    "CHANNEL_DELETE",
    "THREAD_CREATE",
    "GUILD_ROLE_CREATE",
    "GUILD_ROLE_DELETE",
    "GUILD_EMOJIS_UPDATE",
    "GUILD_MEMBER_ADD",
    "GUILD_MEMBER_UPDATE",
    "GUILD_MEMBER_REMOVE",
    "GUILD_MEMBERS_CHUNK",
    "MESSAGE_CREATE",
    "MESSAGE_UPDATE",
    "MESSAGE_DELETE",
    "MESSAGE_DELETE_BULK",
    "VOICE_STATE_UPDATE",
    "UNKNOWN_EVENT",
    "",
];

/// Field names the wire structs read, so generated objects reach the field parsers.
const KEYS: [&str; 24] = [
    "id",
    "guild_id",
    "channel_id",
    "user_id",
    "user",
    "member",
    "author",
    "roles",
    "role",
    "role_id",
    "emojis",
    "members",
    "channels",
    "permission_overwrites",
    "avatar",
    "icon",
    "joined_at",
    "edited_timestamp",
    "discriminator",
    "permissions",
    "allow",
    "deny",
    "ids",
    "type",
];

fn scalar() -> impl Strategy<Value = Value> {
    prop_oneof![
        Just(Value::Null),
        any::<bool>().prop_map(Value::from),
        any::<i64>().prop_map(Value::from),
        any::<u64>().prop_map(Value::from),
        any::<f64>().prop_filter("finite", |number| number.is_finite()).prop_map(Value::from),
        any::<u64>().prop_map(|number| Value::from(number.to_string())),
        Just(Value::from("2024-02-29T23:59:60.123456+14:00")),
        Just(Value::from("a_0123456789abcdef0123456789abcdef")),
        "\\PC{0,24}".prop_map(Value::from),
    ]
}

fn value() -> impl Strategy<Value = Value> {
    scalar().prop_recursive(4, 64, 8, |inner| {
        prop_oneof![
            proptest::collection::vec(inner.clone(), 0..6).prop_map(Value::Array),
            proptest::collection::vec((prop::sample::select(&KEYS[..]), inner), 0..8).prop_map(|fields| Value::Object(
                fields.into_iter().map(|(name, value)| (name.to_owned(), value)).collect::<Map<_, _>>()
            )),
        ]
    })
}

fn apply(cache: &Cache, event: &str, body: &Value) {
    let raw = RawValue::from_string(body.to_string()).unwrap();
    cache.apply(event, &raw);
}

proptest! {
    #[test]
    fn arbitrary_json_never_panics(events in proptest::collection::vec((prop::sample::select(&EVENTS[..]), value()), 1..12)) {
        let cache = Cache::new(CachePolicy::default());
        for (event, body) in &events {
            apply(&cache, event, body);
        }
        let _ = cache.dump();
        cache.sweep();
    }

    #[test]
    fn arbitrary_bytes_never_panic(event in prop::sample::select(&EVENTS[..]), bytes in proptest::collection::vec(any::<u8>(), 0..256)) {
        let cache = Cache::new(CachePolicy::default());
        if let Ok(raw) = serde_json::from_slice::<&RawValue>(&bytes) {
            cache.apply(event, raw);
        }
    }

    #[test]
    fn timestamps_and_hashes_from_any_string_never_panic(text in "\\PC{0,40}", joined_at in "[0-9:+ZT.-]{0,32}") {
        let cache = Cache::new(CachePolicy::default());
        let body = json!({"id": "5", "guild_id": "1", "user": {"id": "5", "avatar": text}, "joined_at": joined_at, "premium_since": text});
        apply(&cache, "GUILD_MEMBER_ADD", &body);
    }

    #[test]
    fn guilds_round_trip_through_dump(id in 1u64..u64::MAX, name in "\\PC{0,32}", channels in proptest::collection::btree_set(1u64..u64::MAX, 0..6)) {
        let cache = Cache::new(CachePolicy::default());
        let payloads: Vec<Value> = channels.iter().map(|channel_id| json!({"id": channel_id.to_string(), "type": 0, "name": "c"})).collect();
        apply(&cache, "GUILD_CREATE", &json!({"id": id.to_string(), "name": name, "channels": payloads}));
        let dump = cache.dump();
        prop_assert_eq!(dump.guilds.len(), 1);
        prop_assert_eq!(&dump.guilds[0].0.name[..], name.as_str());
        let mut ids = cache.guild_channel_ids(id);
        ids.sort_unstable();
        prop_assert_eq!(ids, channels.into_iter().collect::<Vec<_>>());
    }
}

#[test]
fn deeply_nested_payloads_are_rejected_not_overflowed() {
    let deep = format!("{{\"id\":\"1\",\"channels\":{}{}}}", "[".repeat(100_000), "]".repeat(100_000));
    let cache = Cache::new(CachePolicy::default());
    cache.apply("GUILD_CREATE", &RawValue::from_string(r#"{"id":"1"}"#.into()).unwrap());
    if let Ok(raw) = serde_json::from_str::<&RawValue>(&deep) {
        cache.apply("GUILD_CREATE", raw);
    }
    assert_eq!(cache.guild_ids(), vec![1]);
}
