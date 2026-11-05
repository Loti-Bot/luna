//! `X-RateLimit-*` response headers. Input: newline-separated header values, in the order of
//! `NAMES`.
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
    for (name, value) in NAMES.iter().zip(data.split(|b| *b == b'\n')) {
        if let Ok(v) = HeaderValue::from_bytes(value) {
            map.insert(HeaderName::from_static(name), v);
        }
    }
    let h = BucketHeaders::parse(&map);
    assert!(h.reset_after.is_none_or(|d| d <= Duration::from_hours(24)));
    if let Ok(s) = std::str::from_utf8(data) {
        assert!(parse_seconds(s).is_none_or(|d| d <= Duration::from_hours(24)));
    }
});
