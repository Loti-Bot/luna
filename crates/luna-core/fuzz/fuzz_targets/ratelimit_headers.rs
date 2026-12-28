//! `X-RateLimit-*` response headers. Input: newline-separated values, in the order of `NAMES`.
#![no_main]

use std::time::Duration;

use libfuzzer_sys::fuzz_target;
use luna_core::ratelimit::bucket::{BucketHeaders, parse_seconds};
use reqwest::header::{HeaderMap, HeaderName, HeaderValue};

const NAMES: [&str; 6] = [
    "x-ratelimit-limit",
    "x-ratelimit-remaining",
    "x-ratelimit-reset-after",
    "x-ratelimit-bucket",
    "x-ratelimit-scope",
    "x-ratelimit-global",
];

fuzz_target!(|data: &[u8]| {
    let mut map = HeaderMap::new();
    for (name, value) in NAMES.iter().zip(data.split(|byte| *byte == b'\n')) {
        if let Ok(value) = HeaderValue::from_bytes(value) {
            map.insert(HeaderName::from_static(name), value);
        }
    }

    let headers = BucketHeaders::parse(&map);
    assert!(headers.reset_after.is_none_or(|reset_after| reset_after <= Duration::from_hours(24)));

    if let Ok(text) = std::str::from_utf8(data) {
        assert!(parse_seconds(text).is_none_or(|duration| duration <= Duration::from_hours(24)));
    }
});
