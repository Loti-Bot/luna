//! Property tests for rate limit header parsing, which reads whatever a response carries.

use std::time::Duration;

use luna_core::ratelimit::bucket::{BucketHeaders, parse_seconds};
use proptest::prelude::*;
use reqwest::header::{HeaderMap, HeaderName, HeaderValue};

const NAMES: [&str; 6] = [
    "x-ratelimit-limit",
    "x-ratelimit-remaining",
    "x-ratelimit-reset-after",
    "x-ratelimit-bucket",
    "x-ratelimit-scope",
    "x-ratelimit-global",
];

proptest! {
    #[test]
    fn parse_seconds_is_total_and_capped(s in any::<String>()) {
        if let Some(d) = parse_seconds(&s) {
            prop_assert!(d <= Duration::from_secs(86_400));
        }
    }

    #[test]
    fn parse_seconds_round_trips_finite_values(secs in 0.0f64..86_400.0) {
        let d = parse_seconds(&secs.to_string()).unwrap();
        prop_assert!((d.as_secs_f64() - secs).abs() < 1e-6);
    }

    #[test]
    fn parse_seconds_takes_any_float_spelling(secs in any::<f64>()) {
        let d = parse_seconds(&format!("{secs:e}"));
        prop_assert_eq!(d.is_some(), secs.is_finite() && secs >= 0.0);
    }

    #[test]
    fn arbitrary_header_values_never_panic(values in proptest::collection::vec(proptest::collection::vec(any::<u8>(), 0..40), 6)) {
        let mut map = HeaderMap::new();
        for (name, value) in NAMES.iter().zip(&values) {
            if let Ok(v) = HeaderValue::from_bytes(value) {
                map.insert(HeaderName::from_static(name), v);
            }
        }
        let h = BucketHeaders::parse(&map);
        prop_assert!(h.reset_after.is_none_or(|d| d <= Duration::from_secs(86_400)));
    }

    #[test]
    fn well_formed_headers_parse(limit in any::<u32>(), remaining in any::<u32>(), reset in 0.0f64..1000.0, bucket in "[a-f0-9]{1,32}") {
        let mut map = HeaderMap::new();
        map.insert("x-ratelimit-limit", limit.into());
        map.insert("x-ratelimit-remaining", remaining.into());
        map.insert("x-ratelimit-reset-after", HeaderValue::from_str(&format!("{reset:.3}")).unwrap());
        map.insert("x-ratelimit-bucket", HeaderValue::from_str(&bucket).unwrap());
        let h = BucketHeaders::parse(&map);
        prop_assert_eq!(h.limit, Some(limit));
        prop_assert_eq!(h.remaining, Some(remaining));
        prop_assert_eq!(h.bucket.as_deref(), Some(bucket.as_str()));
        prop_assert!(h.reset_after.is_some());
        prop_assert!(!h.global);
    }
}

#[test]
fn negative_zero_and_specials() {
    assert_eq!(parse_seconds("-0"), Some(Duration::ZERO));
    assert_eq!(parse_seconds("-0.0"), Some(Duration::ZERO));
    for bad in ["NaN", "inf", "-inf", "-1", "", "1s", "0x10"] {
        assert_eq!(parse_seconds(bad), None, "{bad}");
    }
    assert_eq!(parse_seconds("1e300"), Some(Duration::from_secs(86_400)));
}
