//! Dispatch bodies the cache parses. Input: `[event selector, JSON bytes...]`.
#![no_main]

use libfuzzer_sys::fuzz_target;
use luna_core::cache::{Cache, CachePolicy};
use serde_json::value::RawValue;

const EVENTS: [&str; 21] = [
    "READY",
    "USER_UPDATE",
    "GUILD_CREATE",
    "GUILD_UPDATE",
    "GUILD_DELETE",
    "CHANNEL_CREATE",
    "CHANNEL_DELETE",
    "THREAD_UPDATE",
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
    "TYPING_START",
];

fuzz_target!(|data: &[u8]| {
    let [selector, json @ ..] = data else { return };
    let Ok(raw) = serde_json::from_slice::<&RawValue>(json) else { return };
    let cache = Cache::new(CachePolicy::default());
    // Apply twice so update paths that merge over an existing entry run too.
    let event = EVENTS[usize::from(*selector) % EVENTS.len()];
    cache.apply(event, raw);
    cache.apply(event, raw);
    let dump = cache.dump();
    Cache::new(CachePolicy::default()).restore(dump);
});
